"""calibrate.py VALIDATOR_URL OUT_DIR [EXECUTOR_URL] [VIDEOS]: limits of the check, for any model.

The executor generates VIDEOS requests; the validator repeats all denoiser calls of each. The
differences are the honest level. With no EXECUTOR_URL the node checks itself: these limits are
provisional. Limits for a network need executors and validators on different GPU types; the rows of
earlier runs in OUT_DIR stay and count too.

REQUEST is the form of /v1/videos/sync as JSON; MARGIN (default 1.25) is the factor above the largest
honest value. The limits file has the name that the worker looks for (gonka_video/limits/)."""
import json
import os
import sys
import time

import httpx

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from videoval.check import Limits  # noqa: E402

VALIDATOR, OUT = sys.argv[1], sys.argv[2]
EXECUTOR = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] else VALIDATOR
VIDEOS = int(sys.argv[4]) if len(sys.argv) > 4 else 3
FIRST = int(os.environ.get("FIRST", "0"))
PROMPTS = [
    "A red fox running through deep snow in a pine forest, golden hour, cinematic",
    "Aerial shot of waves breaking on a black sand beach, slow motion",
    "A barista pouring latte art in a busy cafe, shallow depth of field",
    "Time-lapse of clouds moving over a mountain ridge at sunrise",
    "A robot arm assembling a watch on a workbench, macro shot",
    "Two children flying a kite on a windy hill, handheld camera",
]
base = json.loads(os.environ["REQUEST"])
c = httpx.Client(timeout=7200)
os.makedirs(OUT, exist_ok=True)
name = ""


def ok(r):
    if r.status_code != 200:
        sys.exit(f"HTTP {r.status_code} {r.text[:400]}")
    return r.json()


with open(f"{OUT}/honest_rows.jsonl", "a") as f:
    for i in range(FIRST, FIRST + VIDEOS):
        t0 = time.time()
        form = dict(base, prompt=PROMPTS[i % len(PROMPTS)], seed=100 + i)
        gen = ok(c.post(f"{EXECUTOR}/v1/videos/committed",
                        files={k: (None, v if isinstance(v, str) else json.dumps(v)) for k, v in form.items()}))
        res = ok(c.post(f"{VALIDATOR}/v1/videos/validation", json=dict(
            request=gen["request"], commitment=gen["commitment"], executor_url=EXECUTOR, call="all")))
        if "rows" not in res:
            sys.exit(f"the check of video {i} failed: {res}")
        name = res["model"]
        for r in res["rows"]:
            f.write(json.dumps(dict(r, video=i, model=name)) + "\n")
        f.flush()
        e = sorted(r["error"] for r in res["rows"])
        print(f"CALIB video {i}: {len(e)} calls, error median {e[len(e) // 2]:.4f} max {e[-1]:.4f}, "
              f"psnr {res['psnr_min']}, {time.time() - t0:.0f}s", flush=True)
rows = [r for r in map(json.loads, open(f"{OUT}/honest_rows.jsonl")) if r["model"] == name]
limits = Limits.calibrate(rows, margin=float(os.environ.get("MARGIN", "1.25")))
open(f"{OUT}/{name}.json", "w").write(limits.to_json())
print(f"CALIB-DONE {OUT}/{name}.json from {limits.samples} honest calls; error limits min {min(limits.error)} "
      f"median {sorted(limits.error)[len(limits.error) // 2]} max {max(limits.error)}", flush=True)
