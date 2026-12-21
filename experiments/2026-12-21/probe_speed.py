"""probe_speed.py [FRAMES ...]: seconds for one guided step (guidance pair as one batch) and peak GPU
memory, at 480x832, BF16. Used to size the experiment plan on a new node."""
import os
import sys
import time

import torch

from videoval.wan import Wan

model = Wan(os.environ["GV_MODEL"])
pos, neg = model.embed("A red fox running through deep snow in a pine forest", "blurry, low quality")
del model.text
torch.cuda.empty_cache()
print(f"{torch.cuda.get_device_name(0)} torch {torch.__version__}, weights loaded: {torch.cuda.memory_allocated() / 2**30:.1f} GiB", flush=True)
for frames in [int(v) for v in sys.argv[1:]] or [33, 81]:
    x = torch.randn(1, 16, (frames - 1) // 4 + 1, 60, 104, device="cuda")
    torch.cuda.reset_peak_memory_stats()
    with torch.inference_mode():
        for i in range(4):
            if i == 1:
                torch.cuda.synchronize(); t0 = time.perf_counter()
            model.velocity(x, 0.7, pos, neg, [5.0])
        torch.cuda.synchronize()
    dt = (time.perf_counter() - t0) / 3
    print(f"PROBE frames {frames}: {dt:.2f} s per guided step, {50 * dt / 60:.1f} min per 50-step generation, "
          f"peak {torch.cuda.max_memory_allocated() / 2**30:.1f} GiB", flush=True)
