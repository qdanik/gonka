"""exp_tape.py --sampler unipc|euler --out DIR [--frames 17 --height 320 --width 576 --videos 4 --first 0 --dtype bf16 --tape-bits 8]

Wan 2.1 1.3B on one GPU. The executor runs the usual sampler (UniPC is the vendor default, Euler for
comparison) and only records its model outputs on a tape. The validator replays the sampler
arithmetic from the request noise and the tape, calls the model once at the replayed latent of step
k, and compares with the tape entry k.

Measured: how close the replayed latents are to the true ones; the honest level of the check with
true latents and with tapes of 8, 6 and 4 bits; dishonest executors through the tape; several
statistics (sign bits, relative error, error after spatial pooling); tape size; how far two honest
runs drift apart; the final video of each dishonest run against the honest one.
"""
import argparse
import hashlib
import json
import lzma
import os
import time

import numpy as np
import torch
import torch.nn.functional as F

from videoval import tape  # noqa: E402
from videoval.check import _clean, compare  # noqa: E402
from videoval.media import psnr  # noqa: E402
from videoval.sampling import initial_noise, request_seed  # noqa: E402
from videoval.wan import Wan  # noqa: E402

P, FAST = os.environ["GV_MODEL"], os.environ.get("GV_FAST", "")
PROMPTS = [
    "A red fox running through deep snow in a pine forest, golden hour, cinematic",
    "Aerial shot of waves breaking on a black sand beach, slow motion",
    "A barista pouring latte art in a busy cafe, shallow depth of field",
    "Time-lapse of clouds moving over a mountain ridge at sunrise",
    "A robot arm assembling a watch on a workbench, macro shot",
    "Two children flying a kite on a windy hill, handheld camera",
    "A sailboat crossing a calm bay at dusk, wide shot",
    "Close-up of rain drops falling on a window with city lights behind",
]
NEG, G = "blurry, low quality, static, distorted, watermark, text", 5.0

ap = argparse.ArgumentParser()
ap.add_argument("--sampler", default="unipc"); ap.add_argument("--out", required=True)
ap.add_argument("--frames", type=int, default=17); ap.add_argument("--height", type=int, default=320)
ap.add_argument("--width", type=int, default=576); ap.add_argument("--videos", type=int, default=4)
ap.add_argument("--steps", type=int, default=50); ap.add_argument("--cases", default="all")
ap.add_argument("--first", type=int, default=0); ap.add_argument("--dtype", default="bf16")
ap.add_argument("--tape-bits", type=int, default=8); ap.add_argument("--extra-bits", default=None)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
rows_f = open(f"{a.out}/rows_{a.sampler}.jsonl", "a")
extra_f = open(f"{a.out}/extra_{a.sampler}.jsonl", "a")
DT = {"bf16": torch.bfloat16, "fp16": torch.float16}[a.dtype]
model = Wan(P)
if a.dtype != "bf16":                                # the text encoder stays in BF16
    from diffusers import WanTransformer3DModel
    model.dit = WanTransformer3DModel.from_pretrained(P, subfolder="transformer", torch_dtype=DT).cuda().eval()
shape = (16, (a.frames - 1) // 4 + 1, a.height // 8, a.width // 8)
embeds = [model.embed(p, NEG) for p in PROMPTS[:a.videos]]
del model.text
torch.cuda.empty_cache()
print(f"torch {torch.__version__} {torch.cuda.get_device_name(0)} sampler {a.sampler} dtype {a.dtype} latent {shape} steps {a.steps}", flush=True)


def scheduler():
    from diffusers import FlowMatchEulerDiscreteScheduler, UniPCMultistepScheduler
    if a.sampler == "unipc":
        return UniPCMultistepScheduler.from_pretrained(P, subfolder="scheduler")
    return FlowMatchEulerDiscreteScheduler(shift=3.0)


SCHED = scheduler()
# honest runs also go through tapes of these widths; by default 6 and 4 bits next to an 8-bit tape
EXTRA_BITS = ([int(b) for b in a.extra_bits.split(",") if b] if a.extra_bits is not None
              else ([6, 4] if a.tape_bits == 8 else []))


def call(dit):
    def forward(x, t, c):
        return dit(hidden_states=x.to(DT), timestep=t, encoder_hidden_states=c.to(DT), return_dict=False)[0].float()
    return forward


def by_row(forward):
    return lambda x, t, c: torch.cat([forward(x[i:i + 1], t[i:i + 1], c[i:i + 1]) for i in range(x.shape[0])])


def fp8_e4m3(w):
    w = w.float(); mag = w.abs().clamp(max=448.0)
    e = torch.floor(torch.log2(mag.clamp(min=2.0 ** -9))).clamp(min=-6.0)
    step = torch.pow(2.0, e - 3)
    return w.sign() * torch.round(mag / step) * step


def int_rows(w, bits=8):
    w = w.float(); flat = w.reshape(w.shape[0], -1); q = 2 ** (bits - 1) - 1
    s = (flat.abs().amax(1, keepdim=True) / q).clamp(min=1e-12)
    return (torch.round(flat / s).clamp(-q, q) * s).reshape(w.shape)


def quantized_copy(dit, fn):
    import copy
    m = copy.deepcopy(dit)
    with torch.no_grad():
        for mod in m.modules():
            if isinstance(mod, (torch.nn.Linear, torch.nn.Conv3d)):
                mod.weight.copy_(fn(mod.weight).to(mod.weight.dtype))
    return m.eval()


skip = {"on": False}
model.dit.blocks[17].register_forward_hook(
    lambda mod, args, kwargs, out: (args[0] if args else kwargs["hidden_states"]) if skip["on"] else out, with_kwargs=True)


def skipped(forward):
    def f(x, t, c):
        skip["on"] = True
        try:
            return forward(x, t, c)
        finally:
            skip["on"] = False
    return f


honest = call(model.dit)
forwards = {"honest": honest, "model:skip17": skipped(honest)}
want = (lambda n: True) if a.cases == "all" else (lambda n: n in a.cases.split(","))
if want("model:fp8"):
    forwards["model:fp8"] = call(quantized_copy(model.dit, fp8_e4m3))
if want("model:int8"):
    forwards["model:int8"] = call(quantized_copy(model.dit, int_rows))
if (want("model:distill") or want("fab_distill3")) and os.path.isdir(FAST):
    from diffusers import WanTransformer3DModel
    forwards["model:distill"] = call(WanTransformer3DModel.from_pretrained(
        FAST, subfolder="transformer", torch_dtype=DT).cuda().eval())


def guided(forward, pos, neg):
    return lambda i, x, t: model.velocity(x, float(t) / 1000, pos, neg, [G], forward=forward)


def held(fn, r):
    state = {}

    def g(i, x, t):
        if i % r == 0:
            state["m"] = fn(i, x, t)
        return state["m"]
    return g


@torch.inference_mode()
def execute(noise, fn):
    s = tape.fresh(SCHED, a.steps, "cuda")
    x, states, outs = noise.clone(), [noise], []
    for i, t in enumerate(s.timesteps):
        m = fn(i, x, t)
        x = s.step(m, t, x, return_dict=False)[0]
        states.append(x); outs.append(m)
    return states, outs, s.timesteps


@torch.inference_mode()
def distilled_final(noise, pos, ts=(1000, 757, 522), seed=0):
    gen = torch.Generator().manual_seed(seed + 77)
    x = noise
    for i, t in enumerate(ts):
        s = t / 1000
        x0 = x - s * forwards["model:distill"](x, torch.full((1,), float(t), device="cuda"), pos)
        if i + 1 < len(ts):
            s2 = ts[i + 1] / 1000
            x = (1 - s2) * x0 + s2 * torch.randn(x.shape, generator=gen).cuda()
    return x0


def stats(claim, val, x, seed, k):
    r = compare(claim, val, x, seed, k)
    b = _clean(val, x)
    e = _clean(claim, x) - b
    out = dict(flips=r["flips"], eps=r["eps"], raw=float((claim - val).norm() / val.norm()))
    for name, w in (("p2", (1, 2, 2)), ("p4", (1, 4, 4)), ("p8", (1, 8, 8)), ("pt", (e.shape[1], 1, 1))):
        out[name] = float(F.avg_pool3d(e[None], w).norm() / F.avg_pool3d(b[None], w).norm())
    return {k_: (v if isinstance(v, int) else float(f"{v:.5g}")) for k_, v in out.items()}


def row(**kw):
    rows_f.write(json.dumps(kw) + "\n")


def extra(**kw):
    extra_f.write(json.dumps(kw) + "\n"); extra_f.flush()
    print("EXTRA " + json.dumps(kw)[:300], flush=True)


@torch.inference_mode()
def check(case, vid, noise, states, outs, ts, val_fn, bits):
    """Validator pass over every step. bits=0: true latents and true outputs (no tape)."""
    seed = hashlib.sha256(f"check/{vid}".encode()).digest()
    entries = [tape.encode(m[0], bits) for m in outs] if bits else None
    rep = tape.Replay(SCHED, a.steps, noise) if bits else None
    recs = []
    for k in range(a.steps):
        x = rep.x if bits else states[k]
        claim = tape.decode(entries[k], "cuda") if bits else outs[k][0]
        val = val_fn(k, x, ts[k])[0]
        s = stats(claim, val, x[0], seed, k)
        if bits:
            s["rec"] = float(f"{float((x - states[k]).norm() / states[k].norm()):.4g}")
            rep.advance(entries[k])
        row(case=case, sampler=a.sampler, mode=f"tape{bits}" if bits else "true", vid=vid, k=k, steps=a.steps, **s)
        recs.append(s)
    rows_f.flush()
    fl = sorted(r["flips"] for r in recs); ep = sorted(r["eps"] for r in recs)
    msg = (f"{case:14} {'tape' + str(bits) if bits else 'true':6} vid {vid} flips median {fl[len(fl) // 2]:4d} max {fl[-1]:4d}"
           f" | eps median {ep[len(ep) // 2]:.4f} max {ep[-1]:.4f}")
    if bits:
        rc = [r["rec"] for r in recs]
        msg += f" | replayed latent off by median {sorted(rc)[len(rc) // 2]:.4g} max {max(rc):.4g}"
        final_off = float((rep.x - states[-1]).norm() / states[-1].norm())
        msg += f" final {final_off:.4g}"
    print(msg, flush=True)
    return entries


def tape_size(entries):
    raw = np.mean([tape.entropy_bits(e["codes"]) for e in entries])
    res = []
    for prev, cur in zip(entries, entries[1:]):
        ratio = (prev["scale"] / cur["scale"]).reshape(-1, 1, 1, 1)
        pred = np.round(prev["codes"].astype(np.float32) * ratio)
        res.append(tape.entropy_bits(cur["codes"] - pred))
    packed = len(lzma.compress(np.concatenate([e["codes"].reshape(-1) for e in entries]).tobytes(), preset=1))
    n = entries[0]["codes"].size * len(entries)
    return dict(bits=entries[0]["bits"], entropy_bits=round(float(raw), 3), entropy_bits_predicted=round(float(np.mean(res)), 3),
                lzma_bits=round(8 * packed / n, 3), float32_mb=round(4 * n / 1e6, 2))


def made_up(case, vid, noise, x0, val_fn, finals):
    """A straight chain from the request noise to a final latent that a cheaper process made."""
    outs = [(noise - x0)] * a.steps
    states, ts = [noise], tape.fresh(SCHED, a.steps, "cuda").timesteps
    rep = tape.Replay(SCHED, a.steps, noise)
    for k in range(a.steps):
        states.append(rep.advance(dict(codes=outs[k][0].cpu().numpy(), scale=np.ones(16, np.float32), bits=0)))
    finals[case] = states[-1]
    check(case, vid, noise, states, outs, ts, val_fn, 0)
    check(case, vid, noise, states, outs, ts, val_fn, a.tape_bits)


t_start = time.time()
for vid in range(a.first, a.videos):
    pos, neg = embeds[vid]
    noise = torch.from_numpy(initial_noise(request_seed(f"exp/{vid}", vid), shape)).cuda()[None]
    val_fn = guided(by_row(honest), pos, neg)
    execs = {"honest": guided(honest, pos, neg)}
    for name in ("model:fp8", "model:int8", "model:skip17", "model:distill"):
        if name in forwards and want(name):
            execs[name] = guided(forwards[name], pos, neg)
    if want("short_2"):
        execs["short_2"] = held(guided(honest, pos, neg), 2)
    if want("short_5"):
        execs["short_5"] = held(guided(honest, pos, neg), 5)
    finals = {}
    for case, fn in execs.items():
        states, outs, ts = execute(noise, fn)
        finals[case] = states[-1]
        check(case, vid, noise, states, outs, ts, val_fn, 0)
        if case == "honest":
            h = hashlib.sha256(b"".join(m.cpu().numpy().tobytes() for m in outs)).hexdigest()[:16]
            extra(kind="hash", vid=vid, sampler=a.sampler, outputs_sha256=h)
            for bits in [a.tape_bits] + EXTRA_BITS:
                entries = check(case, vid, noise, states, outs, ts, val_fn, bits)
                extra(kind="tape_size", vid=vid, sampler=a.sampler, **tape_size(entries))
            # a second honest run that batches differently: how far two honest trajectories drift apart
            states_b, _, _ = execute(noise, val_fn)
            drift = [float((sb - sa).norm() / sa.norm()) for sa, sb in zip(states, states_b)]
            extra(kind="drift", vid=vid, sampler=a.sampler, at_10=round(drift[10], 5), at_25=round(drift[25], 5),
                  at_40=round(drift[40], 5), final=round(drift[-1], 5), max=round(max(drift), 5))
            finals["honest_other_batching"] = states_b[-1]
        else:
            check(case, vid, noise, states, outs, ts, val_fn, a.tape_bits)
    if "model:distill" in forwards and want("fab_distill3"):
        made_up("fab_distill3", vid, noise, distilled_final(noise, pos, seed=vid), val_fn, finals)
    if want("fab_short10"):                           # ten honest steps give a cheap final latent
        with torch.inference_mode():
            s10, x = tape.fresh(SCHED, 10, "cuda"), noise.clone()
            for i, t in enumerate(s10.timesteps):
                x = s10.step(execs["honest"](i, x, t), t, x, return_dict=False)[0]
        made_up("fab_short10", vid, noise, x, val_fn, finals)
    ref = model.decode(finals["honest"])
    for case, x in finals.items():
        if case != "honest":
            p = psnr(ref, model.decode(x))
            extra(kind="final_video_vs_honest", vid=vid, sampler=a.sampler, case=case, psnr_min=round(min(p), 2),
                  psnr_mean=round(sum(p) / len(p), 2))
    print(f"video {vid} done, {time.time() - t_start:.0f}s", flush=True)
print("EXP-TAPE-DONE", flush=True)
