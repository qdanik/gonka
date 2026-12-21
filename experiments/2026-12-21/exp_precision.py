"""exp_precision.py --out DIR: the honest level of one step in three precision classes.

The same latents go through the Wan 2.1 1.3B transformer in BF16, FP16 and FP32, each with three
batch layouts (guidance pair as one batch, row by row, two requests together). The difference
between layouts of one class is the honest noise of that class on one GPU. The difference to FP32
is the rounding error of the class. Also: FP32 on the CPU against FP32 on the GPU, a full generation
in each class (overflow check for FP16) and the final videos against the FP32 one.
"""
import argparse
import hashlib
import json
import os
import time

import torch

from videoval import tape  # noqa: E402
from videoval.check import compare  # noqa: E402
from videoval.media import psnr  # noqa: E402
from videoval.sampling import initial_noise, request_seed  # noqa: E402
from videoval.wan import Wan  # noqa: E402

P = os.environ["GV_MODEL"]
PROMPTS = ["A red fox running through deep snow in a pine forest, golden hour, cinematic",
           "Aerial shot of waves breaking on a black sand beach, slow motion"]
NEG, G = "blurry, low quality, static, distorted, watermark, text", 5.0
ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True); ap.add_argument("--frames", type=int, default=17)
ap.add_argument("--height", type=int, default=320); ap.add_argument("--width", type=int, default=576)
ap.add_argument("--steps", type=int, default=50); ap.add_argument("--cpu-steps", type=int, default=3)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
out_f = open(f"{a.out}/precision.jsonl", "a")
from diffusers import FlowMatchEulerDiscreteScheduler, WanTransformer3DModel  # noqa: E402

model = Wan(P)
shape = (16, (a.frames - 1) // 4 + 1, a.height // 8, a.width // 8)
embeds = [model.embed(p, NEG) for p in PROMPTS]
del model.text
torch.cuda.empty_cache()
SCHED = FlowMatchEulerDiscreteScheduler(shift=3.0)
noises = [torch.from_numpy(initial_noise(request_seed(f"exp/{v}", v), shape)).cuda()[None] for v in range(2)]
print(f"torch {torch.__version__} {torch.cuda.get_device_name(0)} latent {shape}", flush=True)


def call(dit, dtype):
    return lambda x, t, c: dit(hidden_states=x.to(dtype), timestep=t, encoder_hidden_states=c.to(dtype),
                               return_dict=False)[0].float()


def by_row(forward):
    return lambda x, t, c: torch.cat([forward(x[i:i + 1], t[i:i + 1], c[i:i + 1]) for i in range(x.shape[0])])


@torch.inference_mode()
def generate(forward, vid):
    s = tape.fresh(SCHED, a.steps, "cuda")
    x, states = noises[vid].clone(), [noises[vid]]
    pos, neg = embeds[vid]
    for t in s.timesteps:
        x = s.step(model.velocity(x, float(t) / 1000, pos, neg, [G], forward=forward), t, x, return_dict=False)[0]
        states.append(x)
    return states, s.timesteps


base = call(model.dit, torch.bfloat16)
traj = [generate(base, v) for v in range(2)]
ts = traj[0][1]
picked = [(v, k) for v in range(2) for k in range(0, a.steps, 5)]
vel, frames, bad = {}, {}, {}
for name, dtype in (("bf16", torch.bfloat16), ("fp16", torch.float16), ("fp32", torch.float32)):
    dit = WanTransformer3DModel.from_pretrained(P, subfolder="transformer", torch_dtype=dtype).cuda().eval()
    fwd = call(dit, dtype)
    t0 = time.time()
    with torch.inference_mode():
        for v, k in picked:
            x, (pos, neg), sigma = traj[v][0][k], embeds[v], float(ts[k]) / 1000
            o, (pos_o, neg_o) = traj[1 - v][0][k], embeds[1 - v]
            vel[name, "pair", v, k] = model.velocity(x, sigma, pos, neg, [G], forward=fwd)[0].cpu()
            vel[name, "rows", v, k] = model.velocity(x, sigma, pos, neg, [G], forward=by_row(fwd))[0].cpu()
            vel[name, "two", v, k] = model.velocity(torch.cat([x, o]), sigma, torch.cat([pos, pos_o]),
                                                    torch.cat([neg, neg_o]), [G, G], forward=fwd)[0].cpu()
    bad[name] = sum(int((~torch.isfinite(vel[key])).sum()) for key in vel if key[0] == name)
    states, _ = generate(fwd, 0)
    finite = bool(torch.isfinite(states[-1]).all())
    frames[name] = model.decode(states[-1]) if finite else None
    print(f"{name}: {len(picked)} states x 3 layouts in {time.time() - t0:.0f}s, non-finite values {bad[name]}, "
          f"full generation finite: {finite}", flush=True)
    if name == "fp32" and a.cpu_steps:
        cpu = dit.float().cpu()
        fc = call(cpu, torch.float32)
        with torch.inference_mode():
            for v, k in picked[:a.cpu_steps]:
                x, (pos, neg) = traj[v][0][k].cpu(), embeds[v]
                t1 = time.time()
                vel["fp32", "cpu", v, k] = model.velocity(x, float(ts[k]) / 1000, pos.cpu(), neg.cpu(), [G], forward=fc)[0]
                print(f"  cpu fp32 step in {time.time() - t1:.0f}s", flush=True)
    del dit, fwd
    torch.cuda.empty_cache()


def med(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2]


def pair(a_key, b_key, states=picked):
    eps, raw, flips = [], [], []
    for v, k in states:
        x = traj[v][0][k][0].cpu()
        va, vb = vel[(*a_key, v, k)], vel[(*b_key, v, k)]
        r = compare(va, vb, x, hashlib.sha256(b"prec").digest(), k)
        eps.append(r["eps"]); flips.append(r["flips"]); raw.append(float((va - vb).norm() / vb.norm()))
    res = dict(a="/".join(a_key), b="/".join(b_key), n=len(eps), eps_median=float(f"{med(eps):.4g}"), eps_max=float(f"{max(eps):.4g}"),
               raw_median=float(f"{med(raw):.4g}"), flips_median=med(flips), flips_max=max(flips))
    out_f.write(json.dumps(res) + "\n"); out_f.flush()
    print("PREC " + json.dumps(res), flush=True)


for name in ("bf16", "fp16", "fp32"):
    pair((name, "pair"), (name, "rows"))
    pair((name, "pair"), (name, "two"))
for name in ("bf16", "fp16"):
    pair((name, "pair"), ("fp32", "pair"))
pair(("bf16", "pair"), ("fp16", "pair"))
if a.cpu_steps:
    pair(("fp32", "cpu"), ("fp32", "pair"), picked[:a.cpu_steps])
    pair(("bf16", "pair"), ("fp32", "cpu"), picked[:a.cpu_steps])
for name in ("bf16", "fp16"):
    if frames[name] is not None and frames["fp32"] is not None:
        p = psnr(frames["fp32"], frames[name])
        res = dict(kind="final_video_vs_fp32", cls=name, psnr_min=round(min(p), 2), psnr_mean=round(sum(p) / len(p), 2))
        out_f.write(json.dumps(res) + "\n"); print("PREC " + json.dumps(res), flush=True)
print("EXP-PRECISION-DONE", flush=True)
