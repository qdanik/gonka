"""exp_det.py [FRAMES HEIGHT WIDTH]: is one request bit-identical when it is generated again on the same node?
Prints a hash of every model output and of the final latent for the vendor sampler and for Euler,
two generations in one process. Run it in two processes and compare the lines."""
import hashlib
import os
import sys

import torch

from videoval import tape  # noqa: E402
from videoval.sampling import initial_noise, request_seed  # noqa: E402
from videoval.wan import Wan  # noqa: E402

P = os.environ["GV_MODEL"]
from diffusers import FlowMatchEulerDiscreteScheduler, UniPCMultistepScheduler  # noqa: E402

model = Wan(P)
pos, neg = model.embed("A red fox running through deep snow in a pine forest, golden hour, cinematic",
                       "blurry, low quality, static, distorted, watermark, text")
frames, height, width = [int(v) for v in sys.argv[1:4]] or (17, 320, 576)
shape = (16, (frames - 1) // 4 + 1, height // 8, width // 8)
noise = torch.from_numpy(initial_noise(request_seed("exp/0", 0), shape)).cuda()[None]
for name, sched in (("unipc", UniPCMultistepScheduler.from_pretrained(P, subfolder="scheduler")),
                    ("euler", FlowMatchEulerDiscreteScheduler(shift=3.0))):
    for run in (1, 2):
        with torch.inference_mode():
            s = tape.fresh(sched, 50, "cuda")
            x, h = noise.clone(), hashlib.sha256()
            for t in s.timesteps:
                m = model.velocity(x, float(t) / 1000, pos, neg, [5.0])
                h.update(m.cpu().numpy().tobytes())
                x = s.step(m, t, x, return_dict=False)[0]
        print(f"DET {name} run {run}: outputs {h.hexdigest()[:16]} final {hashlib.sha256(x.cpu().numpy().tobytes()).hexdigest()[:16]}", flush=True)
