"""summarize_bind.py DIR [WINDOW]: tables for exp_bind.py.

The limit of step k is 1.25 times the largest honest value of steps k-W..k+W. The honest values are
the honest checks of exp_bind.py and, when present, of exp_tape.py with the UniPC sampler."""
import collections
import json
import os
import sys

d = sys.argv[1]
W = int(sys.argv[2]) if len(sys.argv) > 2 else 2
rows = [json.loads(l) for l in open(f"{d}/rows_bind.jsonl")]
bind = [r for r in rows if r.get("part") == "bind"]
hon = [r for r in bind if r["case"] == "honest"]
if os.path.exists(f"{d}/rows_unipc.jsonl"):
    hon += [r for r in map(json.loads, open(f"{d}/rows_unipc.jsonl")) if r["case"] == "honest" and r["mode"] == "true"]
steps = hon[0]["steps"]


def med(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2]


print(f"bind: honest pool {len(hon)} checks; share of checks over the limit of their step, by ten steps")
for stat in ("eps", "pt"):
    lim = {k: 1.25 * max(r[stat] for r in hon if abs(r["k"] - k) <= W) for k in range(steps)}
    print(f"statistic {stat}")
    print(f"{'case':14} {'n':>4} | {'all':>6} | " + " ".join(f"{f'{i}-{i + 9}':>6}" for i in range(0, steps, 10)) + " | median value by ten steps")
    for case in dict.fromkeys(r["case"] for r in bind):
        cs = [r for r in bind if r["case"] == case]
        cells, meds = [], []
        for i in range(0, steps, 10):
            part = [r for r in cs if i <= r["k"] < i + 10]
            cells.append(f"{100 * sum(r[stat] > lim[r['k']] for r in part) / len(part):6.1f}")
            meds.append(f"{med([r[stat] for r in part]):.3f}")
        print(f"{case:14} {len(cs):4d} | {100 * sum(r[stat] > lim[r['k']] for r in cs) / len(cs):6.1f} | " + " ".join(cells) + " | " + " ".join(meds))

print("\ncorr: coefficient of the latent before step k on the request noise")
print(f"{'k':>3} {'sigma':>6} | {'right noise':>11} {'noise of another request':>25} {'re-noised cache':>16} | {'chance level':>12}")
by = collections.defaultdict(list)
for r in rows:
    if r.get("part") == "corr":
        by[r["k"]].append(r)
for k, v in sorted(by.items()):
    print(f"{k:3d} {v[0]['sigma']:6.3f} | {med([r['right'] for r in v]):11.4f} {max((abs(r['wrong']) for r in v)):25.4f} "
          f"{med([r['renoised'] for r in v]):16.4f} | {max(r['floor'] for r in v):12.2g}")

print("\ncodec: bits per value, share of float32, speed on one CPU core")
by = collections.defaultdict(list)
for r in rows:
    if r.get("part") == "codec":
        by[(r["bits"], r["source"], r["packer"])].append(r)
for (bits, src, name), v in by.items():
    print(f"{bits}-bit {src:9} {name:7} {med([r['bits_per_value'] for r in v]):6.3f} bits  {100 * med([r['of_float32'] for r in v]):5.1f}% of float32  "
          f"{med([r['mb_per_s'] for r in v]):7.1f} M values/s  {med([r['pack_ms_per_step'] for r in v]):6.1f} ms/step  "
          f"(ideal {med([r['ideal_bits'] for r in v]):.3f} bits, exact {all(r['exact'] for r in v)})")

print("\nresume: ten steps computed again from a kept latent")
by = collections.defaultdict(list)
for r in rows:
    if r.get("part") == "resume":
        by[(r["layout"], r["c"])].append(r)
print(f"{'batching':8} {'from':>4} | {'same bits %':>11} | latent drift after 1 / 5 / 10 steps (max) | output error after 1 / 5 / 10 steps (max) | flips of 4096 after 10 (max)")
for (layout, c), v in sorted(by.items()):
    f = lambda key, j: max(r[key] for r in v if r["j"] == j)  # noqa: E731
    print(f"{layout:8} {c:4d} | {100 * sum(r['same_bits'] for r in v) / len(v):11.1f} | "
          f"{f('drift', 0):10.2e} {f('drift', 4):10.2e} {f('drift', 9):10.2e}         | "
          f"{f('eps', 0):8.4f} {f('eps', 4):8.4f} {f('eps', 9):8.4f}             | {f('flips', 9):5d}")
