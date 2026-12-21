"""per_step.py DIR SAMPLER [WINDOW] [TAPE]: detection with a threshold for each step.

The honest noise is flat in the middle of the schedule and much larger in the first and last steps,
so one limit for all steps is loose for most of them. Here the score of a check at step k is its
value divided by the honest median of steps k-W..k+W, and the limit of step k is the largest honest
score of those steps times 1.25."""
import json
import random
import sys

d, sampler = sys.argv[1], sys.argv[2]
W = int(sys.argv[3]) if len(sys.argv) > 3 else 2
TAPE = sys.argv[4] if len(sys.argv) > 4 else "tape8"
rows = [json.loads(l) for l in open(f"{d}/rows_{sampler}.jsonl")]


def med(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2]


def table(mode, stat):
    hon = [r for r in rows if r["case"] == "honest" and r["mode"] == mode]
    steps = hon[0]["steps"]
    near = {k: [r[stat] for r in hon if abs(r["k"] - k) <= W] for k in range(steps)}
    m = {k: med(v) + 1e-9 for k, v in near.items()}
    lim = {k: 1.25 * max(v) / m[k] for k, v in near.items()}
    # leave-one-video-out: how often an honest check of a video exceeds limits made without it
    vids = sorted({r["vid"] for r in hon})
    fp = n = 0
    for v in vids:
        rest = [r for r in hon if r["vid"] != v]
        for r in hon:
            if r["vid"] == v:
                vals = [x[stat] for x in rest if abs(x["k"] - r["k"]) <= W]
                n += 1
                fp += r[stat] / (med(vals) + 1e-9) > 1.25 * max(vals) / (med(vals) + 1e-9)
    out = {}
    random.seed(5)
    for case in dict.fromkeys(r["case"] for r in rows):
        cs = [r for r in rows if r["case"] == case and r["mode"] == mode]
        if not cs:
            continue
        hit = [r[stat] / m[r["k"]] > lim[r["k"]] for r in cs]
        one = 100 * sum(hit) / len(hit)
        four = 100 * sum(any(random.choices(hit, k=4)) for _ in range(4000)) / 4000
        out[case] = (len(cs), one, four)
    return out, 100 * fp / n, med([lim[k] for k in range(steps)])


for stat in ("eps", "flips", "pt"):
    a, fa, la = table("true", stat)
    b, fb, lb = table(TAPE, stat)
    print(f"\nstatistic {stat}, window +-{W} steps: median limit {la:.2f} x honest median (true latents), {lb:.2f} ({TAPE}); "
          f"honest checks over the limit when their video is left out: {fa:.1f}% / {fb:.1f}%")
    print(f"{'case':14} {'n':>4} | true latents: 1 check %, any of 4 % | {TAPE}: 1 check %, any of 4 %")
    for case in a:
        x, y = a[case], b.get(case)
        print(f"{case:14} {x[0]:4d} | {x[1]:22.1f} {x[2]:12.1f} | " + (f"{y[1]:20.1f} {y[2]:12.1f}" if y else ""))
