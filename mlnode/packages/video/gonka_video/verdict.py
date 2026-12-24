"""The numbers of a check. This file needs only fingerprints, thus every node can repeat the result.

Difference: how far the answer of the executor is from the answer of the validator. A distilled model is far.

Rounding: the difference in units of the rounding noise of the validator. The validator runs the step again with some
other last bits in the latents, and the change of its own answer is the unit. An honest host is near 1 for each model,
step and prompt. Weights with less precision are above.

Novelty: the path from noise to video is smooth, thus a host that skips a step can only mix the answers of other steps.
We remove from both answers all that the lines near the step predict, and take the cosine of what stays. It is near 1
for a calculated step and near 0 for a mixture.
"""

import math
from dataclasses import asdict, dataclass

import numpy as np

from .fingerprint import groups, unpack

WINDOW = 3  # rounds before and after the selected one
EXACT = 1e-3  # a rest below this part of the line is only the rounding of the line
SMALL = 0.1  # an output with fewer values than this part of the largest output counts only for the difference


@dataclass
class Limits:
    """When to refuse. An honest host with Wan 2.2 or MiniMax H3 passes. README.md has smaller limits for Wan."""

    difference: float = 0.10
    rounding: float = 1.5
    novelty: float = 0.7
    part: float = 0.6
    chain: float = 0.02


def window(k: int, rounds: int) -> list:
    """The rounds near the selected one."""
    return [r for r in range(max(0, k - WINDOW), min(rounds, k + WINDOW + 1)) if r != k]


def _rest(v, near):
    """What stays of v after removal of the span of the rows of `near`."""
    if len(near):
        u, s, _ = np.linalg.svd(np.stack(near).T, full_matrices=False)
        u = u[:, s > 1e-7 * s[0]] if s[0] > 0 else u[:, :0]
        for _ in range(2):
            v = v - u @ (u.T @ v)
    return v


def _cos(line, answer, near):
    a, b = _rest(line, near), _rest(answer, near)
    na, nb = np.linalg.norm(a), np.linalg.norm(b)
    return 0.0 if na <= EXACT * np.linalg.norm(line) or nb == 0 else float(a @ b / (na * nb))


def compare(shapes: list, line, answer, noise: list, near: list) -> dict:
    """The numbers of the selected round.

    Args:
        shapes: the shape of each output row of the round.
        line: fingerprints of the executor, one for each row.
        answer: fingerprints of the validator for the same rows.
        noise: the difference of two runs of the validator, one for each row.
        near: fingerprints of the executor for the rounds in the window, a list of rows for each round.
    """
    rows = []
    for i, shape in enumerate(shapes):
        same = [j for j, s in enumerate(shapes) if s == shape]
        others = [lines[j] for lines in near for j in same] + [line[j] for j in same if j != i]
        width = len(line[i]) // groups(shape)
        cut = [slice(p * width, (p + 1) * width) for p in range(groups(shape))]
        rows.append(
            dict(
                difference=float(np.linalg.norm(line[i] - answer[i]) / max(np.linalg.norm(answer[i]), 1e-30)),
                novelty=_cos(line[i], answer[i], others),
                part=min(_cos(line[i][c], answer[i][c], [o[c] for o in others]) for c in cut),
            )
        )
    size = [math.prod(s) for s in shapes]
    large = [(r, own) for r, own, n in zip(rows, noise, size) if n >= SMALL * max(size)]
    return dict(
        difference=max(r["difference"] for r in rows),
        rounding=math.sqrt(sum((r["difference"] / max(n, 1e-30)) ** 2 for r, n in large) / len(large)),
        novelty=min(r["novelty"] for r, _ in large),
        part=min(r["part"] for r, _ in large),
    )


def judge(opening, chain: float, answer: bytes, noise: list, closed: bytes) -> dict:
    """The numbers of a check from the fingerprints of both nodes and the noise of the validator."""
    line, shapes = opening.close(closed), opening.rows[opening.k]
    near = [v for r, v in opening.near.items() if opening.rows[r] == shapes]
    return dict(compare(shapes, line, unpack(answer, line.shape[1]), noise, near), chain=chain)


def decide(numbers: dict, limits: Limits) -> list:
    """The reasons to refuse. An empty list means that the check passed."""
    lim, bad = asdict(limits), []
    for name, low in dict(difference=False, rounding=False, chain=False, novelty=True, part=True).items():
        value = numbers[name]
        if value != value or (value < lim[name] if low else value > lim[name]):
            bad.append(f"{name} {value:.3g} is {'below' if low else 'above'} {lim[name]:g}")
    return bad
