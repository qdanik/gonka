"""summarize_tape.py DIR SAMPLER: detection through the tape against detection with true latents,
for several statistics, and the side measurements (tape size, drift, final videos).

For one statistic and one mode the honest reference is the honest rows of that mode. A check's score
is its value divided by the honest median of its part of the schedule; the limit is the largest
honest score times 1.25."""
import collections
import json
import random
import sys

d, sampler = sys.argv[1], sys.argv[2]
rows = [json.loads(l) for l in open(f"{d}/rows_{sampler}.jsonl")]
extra = [json.loads(l) for l in open(f"{d}/extra_{sampler}.jsonl")]
PARTS = 5


def part(r):
    return min(PARTS - 1, r["k"] * PARTS // r["steps"])


def med(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2]


def table(mode, stat):
    hon = [r for r in rows if r["case"] == "honest" and r["mode"] == mode]
    m = [med([r[stat] for r in hon if part(r) == p]) for p in range(PARTS)]
    score = lambda r: r[stat] / (m[part(r)] + 1e-9)  # noqa: E731
    hs = [score(r) for r in hon]
    limit = 1.25 * max(hs)
    random.seed(4)
    thr4 = sorted(sum(random.choices(hs, k=4)) for _ in range(4000))[int(0.999 * 3999)]
    out = {}
    for case in dict.fromkeys(r["case"] for r in rows):
        sc = [score(r) for r in rows if r["case"] == case and r["mode"] == mode]
        if not sc:
            continue
        one = 100 * sum(s > limit for s in sc) / len(sc)
        four = sum(sum(random.choices(sc, k=4)) > thr4 for _ in range(2000)) / 20
        out[case] = (len(sc), med(sc), one, four)
    return out, max(hs)


videos = len({r["vid"] for r in rows if r["case"] == "honest" and r["mode"] == "true"})
print(f"sampler {sampler}: {videos} videos, {len(rows)} checks")
for stat in ("flips", "eps", "p2", "p4", "p8", "pt"):
    a, ha = table("true", stat)
    b, hb = table("tape8", stat)
    print(f"\nstatistic {stat}: largest honest score {ha:.2f} (true latents), {hb:.2f} (8-bit tape); limit = 1.25 x that")
    print(f"{'case':14} {'n':>4} | {'true latents: median score, 1 check %, 4 checks %':>50} | {'8-bit tape: median score, 1 check %, 4 checks %':>48}")
    for case in a:
        x, y = a[case], b.get(case)
        right = f"{y[1]:10.2f} {y[2]:10.1f} {y[3]:10.1f}" if y else ""
        print(f"{case:14} {x[0]:4d} | {x[1]:22.2f} {x[2]:12.1f} {x[3]:12.1f} | {right}")
for mode in ("tape6", "tape4"):
    hon = [r for r in rows if r["case"] == "honest" and r["mode"] == mode]
    if hon:
        print(f"\nhonest through {mode}: eps median {med([r['eps'] for r in hon]):.4f}, replayed latent off by median "
              f"{med([r['rec'] for r in hon]):.4g}, max {max(r['rec'] for r in hon):.4g}")
hon8 = [r for r in rows if r["case"] == "honest" and r["mode"] == "tape8"]
hont = [r for r in rows if r["case"] == "honest" and r["mode"] == "true"]
print(f"honest, true latents: eps median {med([r['eps'] for r in hont]):.4f} max {max(r['eps'] for r in hont):.4f}; "
      f"8-bit tape: eps median {med([r['eps'] for r in hon8]):.4f} max {max(r['eps'] for r in hon8):.4f}, replayed latent off by "
      f"median {med([r['rec'] for r in hon8]):.4g} max {max(r['rec'] for r in hon8):.4g}")
by = collections.defaultdict(list)
for e in extra:
    by[e["kind"]].append(e)
for e in by["tape_size"]:
    if e["vid"] == 0:
        print(f"tape size, {e['bits']} bits: entropy {e['entropy_bits']} bits/value, with prediction from the step before "
              f"{e['entropy_bits_predicted']}, lzma {e['lzma_bits']}; float32 latents {e['float32_mb']} MB")
for e in by["drift"]:
    print(f"two honest runs, video {e['vid']}: latents differ by {e['at_10']:.4f} at step 10, {e['at_25']:.4f} at 25, "
          f"{e['at_40']:.4f} at 40, {e['final']:.4f} at the end")
fin = collections.defaultdict(list)
for e in by["final_video_vs_honest"]:
    fin[e["case"]].append(e["psnr_min"])
for case, xs in fin.items():
    print(f"final video against the honest one, {case:22}: PSNR min over frames {', '.join(f'{x:.1f}' for x in xs)} dB")
