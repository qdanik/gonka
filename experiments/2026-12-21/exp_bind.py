"""exp_bind.py --out DIR [--videos 3]

Wan 2.1 1.3B, UniPC, 50 steps, one GPU. Three questions.

bind    Request B has the same prompt as an earlier request A and another seed. The executor has the
        full record of A and wants to answer B with no model call.
          cache_asis     it opens the latents and outputs of A as they are;
          cache_tape     the validator replays the tape of A from the noise of B;
          cache_renoise  it adds (noise B - noise A) to every output of A. A replay from the noise
                         of B then ends at the final latent of A.
        Also: the regression coefficient of a latent on the request noise, for the right noise and
        for the wrong noise.
codec   Real size of the tape and its CPU cost: each step predicted from the step before, then a
        general-purpose compressor.
resume  The executor keeps a few latents only and computes ten steps again from a kept one, with the
        same batching and with another batching. Are the bits equal? If not, how far is the result?
"""
import argparse
import hashlib
import json
import lzma
import math
import os
import time
import zlib

import numpy as np
import torch
import torch.nn.functional as F

from videoval import tape  # noqa: E402
from videoval.check import _clean, compare  # noqa: E402
from videoval.sampling import initial_noise, request_seed  # noqa: E402
from videoval.wan import Wan  # noqa: E402

P = os.environ["GV_MODEL"]
PROMPTS = [
    "A red fox running through deep snow in a pine forest, golden hour, cinematic",
    "Aerial shot of waves breaking on a black sand beach, slow motion",
    "A barista pouring latte art in a busy cafe, shallow depth of field",
    "Time-lapse of clouds moving over a mountain ridge at sunrise",
]
NEG, G = "blurry, low quality, static, distorted, watermark, text", 5.0

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True); ap.add_argument("--videos", type=int, default=3)
ap.add_argument("--frames", type=int, default=17); ap.add_argument("--height", type=int, default=320)
ap.add_argument("--width", type=int, default=576); ap.add_argument("--steps", type=int, default=50)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
out_f = open(f"{a.out}/rows_bind.jsonl", "a")
DT = torch.bfloat16
model = Wan(P)
shape = (16, (a.frames - 1) // 4 + 1, a.height // 8, a.width // 8)
N = math.prod(shape)
embeds = [model.embed(p, NEG) for p in PROMPTS[:a.videos]]
del model.text
torch.cuda.empty_cache()
from diffusers import UniPCMultistepScheduler  # noqa: E402

SCHED = UniPCMultistepScheduler.from_pretrained(P, subfolder="scheduler")
print(f"torch {torch.__version__} {torch.cuda.get_device_name(0)} latent {shape} steps {a.steps}", flush=True)


def honest(x, t, c):
    return model.dit(hidden_states=x.to(DT), timestep=t, encoder_hidden_states=c.to(DT), return_dict=False)[0].float()


def by_row(forward):
    return lambda x, t, c: torch.cat([forward(x[i:i + 1], t[i:i + 1], c[i:i + 1]) for i in range(x.shape[0])])


def guided(forward, pos, neg):
    return lambda i, x, t: model.velocity(x, float(t) / 1000, pos, neg, [G], forward=forward)


@torch.inference_mode()
def execute(noise, fn, given=(), stop=None):
    """The sampler from the request noise. The first len(given) steps take recorded outputs."""
    s = tape.fresh(SCHED, a.steps, "cuda")
    x, states, outs = noise.clone(), [noise], []
    for i, t in enumerate(s.timesteps[:stop]):
        m = given[i] if i < len(given) else fn(i, x, t)
        x = s.step(m, t, x, return_dict=False)[0]
        states.append(x); outs.append(m)
    return states, outs, s.timesteps


def stats(claim, val, x, seed, k):
    r = compare(claim, val, x, seed, k)
    b = _clean(val, x)
    e = _clean(claim, x) - b
    out = dict(flips=r["flips"], eps=r["eps"], pt=float(F.avg_pool3d(e[None], (e.shape[1], 1, 1)).norm()
                                                         / F.avg_pool3d(b[None], (e.shape[1], 1, 1)).norm()))
    return {k_: (v if isinstance(v, int) else float(f"{v:.5g}")) for k_, v in out.items()}


def row(**kw):
    out_f.write(json.dumps(kw) + "\n")


@torch.inference_mode()
def check(case, vid, states, outs, ts, val_fn):
    seed = hashlib.sha256(f"check/{vid}".encode()).digest()
    eps = []
    for k in range(a.steps):
        s = stats(outs[k][0], val_fn(k, states[k], ts[k])[0], states[k][0], seed, k)
        row(part="bind", case=case, vid=vid, k=k, steps=a.steps, **s); eps.append(s["eps"])
    out_f.flush()
    print(f"bind   {case:14} vid {vid} eps by ten steps: "
          + " ".join(f"{sorted(eps[i:i + 10])[5]:.3f}" for i in range(0, a.steps, 10)), flush=True)


def coef(x, n):
    return float((x * n).sum() / (n * n).sum())


def residuals(entries):
    """Each step minus its prediction from the step before. Integer wrap, so no loss."""
    res = [entries[0]["codes"]]
    for prev, cur in zip(entries, entries[1:]):
        ratio = (prev["scale"] / cur["scale"]).reshape(-1, 1, 1, 1)
        pred = np.rint(prev["codes"].astype(np.float32) * ratio).astype(np.int16)
        res.append((cur["codes"].astype(np.int16) - pred).astype(np.int8))
    return res


def restore(res, entries):
    back = [res[0]]
    for i in range(1, len(res)):
        ratio = (entries[i - 1]["scale"] / entries[i]["scale"]).reshape(-1, 1, 1, 1)
        pred = np.rint(back[-1].astype(np.float32) * ratio).astype(np.int16)
        back.append((res[i].astype(np.int16) + pred).astype(np.int8))
    return back


def packers():
    p = {"zlib-1": lambda b: zlib.compress(b, 1), "zlib-6": lambda b: zlib.compress(b, 6),
         "lzma-0": lambda b: lzma.compress(b, preset=0)}
    try:
        import zstandard
        for lvl in (3, 9):
            p[f"zstd-{lvl}"] = zstandard.ZstdCompressor(level=lvl).compress
    except ImportError:
        pass
    return p


def codec(vid, outs):
    for bits in (8, 6):
        torch.cuda.synchronize(); t0 = time.perf_counter()
        entries = [tape.encode(m[0], bits) for m in outs]
        enc_ms = 1000 * (time.perf_counter() - t0) / len(outs)
        t0 = time.perf_counter()
        res = residuals(entries)
        pred_ms = 1000 * (time.perf_counter() - t0) / len(outs)
        exact = all(np.array_equal(b, e["codes"]) for b, e in zip(restore(res, entries), entries))
        n = entries[0]["codes"].size * len(entries)
        ideal = float(np.mean([tape.entropy_bits(r) for r in res]))
        for src, blocks in (("predicted", res), ("plain", [e["codes"] for e in entries])):
            for name, fn in packers().items():
                t0 = time.perf_counter()
                size = sum(len(fn(b.tobytes())) for b in blocks)
                dt = time.perf_counter() - t0
                r = dict(part="codec", vid=vid, bits=bits, source=src, packer=name, bits_per_value=round(8 * size / n, 3),
                         of_float32=round(size / (4 * n), 4), mb_per_s=round(n / 1e6 / dt, 1),
                         pack_ms_per_step=round(1000 * dt / len(blocks), 1), encode_ms_per_step=round(enc_ms, 2),
                         predict_ms_per_step=round(pred_ms, 2), ideal_bits=round(ideal, 3), exact=exact)
                row(**r)
                print("codec  " + json.dumps(r), flush=True)
    out_f.flush()


@torch.inference_mode()
def resume(vid, noise, states, outs, fns):
    seed = hashlib.sha256(f"check/{vid}".encode()).digest()
    for name, fn in fns.items():
        for c in (0, 10, 20, 30, 40):
            st, ou, _ = execute(noise, fn, given=outs[:c], stop=c + 10)
            line = []
            for j in range(10):
                k = c + j
                s = stats(outs[k][0], ou[k][0], st[k][0], seed, k)
                same = bool(torch.equal(ou[k], outs[k]))
                drift = float((st[k + 1] - states[k + 1]).norm() / states[k + 1].norm())
                row(part="resume", layout=name, vid=vid, c=c, j=j, k=k, same_bits=same, drift=float(f"{drift:.4g}"), **s)
                line.append((same, drift, s["eps"]))
            print(f"resume {name:5} vid {vid} from step {c:2d}: same bits {sum(x[0] for x in line)}/10, "
                  f"latent drift after 1/5/10 steps {line[0][1]:.2e} {line[4][1]:.2e} {line[9][1]:.2e}, "
                  f"output error after 1/5/10 steps {line[0][2]:.4f} {line[4][2]:.4f} {line[9][2]:.4f}", flush=True)
    out_f.flush()


t_start = time.time()
for vid in range(a.videos):
    pos, neg = embeds[vid]
    nA = torch.from_numpy(initial_noise(request_seed(f"exp/{vid}", vid), shape)).cuda()[None]
    nB = torch.from_numpy(initial_noise(request_seed(f"exp-b/{vid}", vid), shape)).cuda()[None]
    run_fn, val_fn = guided(honest, pos, neg), guided(by_row(honest), pos, neg)
    sA, oA, ts = execute(nA, run_fn)
    sB, oB, _ = execute(nB, run_fn)
    check("honest", vid, sB, oB, ts, val_fn)
    check("cache_asis", vid, sA, oA, ts, val_fn)
    s2, _, _ = execute(nB, None, given=oA)
    check("cache_tape", vid, s2, oA, ts, val_fn)
    o3 = [m + (nB - nA) for m in oA]
    s3, _, _ = execute(nB, None, given=o3)
    sig = tape.fresh(SCHED, a.steps, "cuda").sigmas
    off = max(float((s3[k] - (sA[k] + float(sig[k]) * (nB - nA))).norm() / sA[k].norm()) for k in range(a.steps + 1))
    end = float((s3[-1] - sA[-1]).norm() / sA[-1].norm())
    print(f"bind   cache_renoise vid {vid}: replayed latents differ from (latent A + sigma * noise change) by at most {off:.2e}; "
          f"final latent differs from the final latent of A by {end:.2e}", flush=True)
    check("cache_renoise", vid, s3, o3, ts, val_fn)
    for k in (0, 5, 10, 20, 30, 40, 45, 48, 49, 50):
        r = dict(part="corr", vid=vid, k=k, sigma=round(float(sig[k]), 4), right=round(coef(sB[k], nB), 4),
                 wrong=round(coef(sA[k], nB), 4), renoised=round(coef(s3[k], nB), 4),
                 floor=float(f"{float(sA[k].norm() / nB.norm()) / math.sqrt(N):.3g}"))
        row(**r)
        print("corr   " + json.dumps(r), flush=True)
    codec(vid, oB)
    resume(vid, nB, sB, oB, {"same": run_fn, "rows": val_fn})
    print(f"video {vid} done, {time.time() - t_start:.0f}s", flush=True)
print("EXP-BIND-DONE", flush=True)
