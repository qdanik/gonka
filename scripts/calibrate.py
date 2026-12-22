"""calibrate.py BASE_URL OUT_DIR [VIDEOS]: thresholds of the step check for the model that a node serves.

The node generates VIDEOS requests and checks every step of each with two batch layouts of the two
guidance rows (two calls, and one batch). The differences are the honest level on one GPU. The script
writes the raw rows and a thresholds file named after the model.

Thresholds from one GPU are provisional. Thresholds for a network need the same checks between
different GPU types. MARGIN (default 1.5) is the factor above the largest honest value.

The request parameters come from the environment, as in test-node.py."""
import json
import os
import sys
import time

import httpx

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from videoval.check import Thresholds  # noqa: E402

BASE, OUT = sys.argv[1], sys.argv[2]
VIDEOS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
FIRST = int(os.environ.get("FIRST", "0"))          # index of the first prompt and seed; rows of earlier runs stay in OUT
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
NEG = "blurry, low quality, static, distorted, watermark, text"
env = os.environ.get
params = dict(frames=int(env("FRAMES", "33")), height=int(env("HEIGHT", "480")), width=int(env("WIDTH", "832")),
              steps=int(env("STEPS", "50")), guidance=float(env("GUIDANCE", "5.0")), shift=float(env("SHIFT", "3.0")),
              fps=int(env("FPS", "16")))
if env("GUIDANCE_2"):
    params["guidance_2"] = float(env("GUIDANCE_2"))
os.makedirs(OUT, exist_ok=True)
http_ = httpx.Client(timeout=7200)
rows, name = [], ""
with open(os.path.join(OUT, "honest_rows.jsonl"), "a") as f:
    for i in range(FIRST, FIRST + VIDEOS):
        t0 = time.time()
        gen = http_.post(f"{BASE}/v1/videos/committed", json=dict(
            prompt=PROMPTS[i % len(PROMPTS)], negative_prompt=NEG, seed=100 + i, request_id=f"calib-{int(t0)}-{i}", **params))
        if gen.status_code != 200:
            sys.exit(f"generation failed: HTTP {gen.status_code} {gen.text[:300]}")
        gen = gen.json()
        cal = http_.post(f"{BASE}/v1/videos/committed/{gen['id']}/calibration")
        if cal.status_code != 200:
            sys.exit(f"calibration failed: HTTP {cal.status_code} {cal.text[:300]}")
        cal = cal.json()
        name = cal["model"]
        for r in cal["rows"]:
            f.write(json.dumps(dict(r, video=i, model=name)) + "\n")
        f.flush()
        rows += cal["rows"]
        flips = sorted(r["flips"] for r in cal["rows"]); eps = sorted(r["eps"] for r in cal["rows"])
        print(f"CALIB video {i}: {len(cal['rows'])} checks, flips median {flips[len(flips) // 2]} max {flips[-1]}, "
              f"eps median {eps[len(eps) // 2]:.4f} max {eps[-1]:.4f}, {time.time() - t0:.0f}s", flush=True)
rows = [r for r in map(json.loads, open(os.path.join(OUT, "honest_rows.jsonl"))) if r["model"] == name]
t = Thresholds.calibrate(rows, margin=float(env("MARGIN", "1.5")))
path = os.path.join(OUT, f"{name or 'model'}.json")
open(path, "w").write(t.to_json())
print(f"CALIB-DONE {path}: {t.samples} honest checks, limits min {min(t.limits)} median {sorted(t.limits)[len(t.limits) // 2]} max {max(t.limits)}", flush=True)
