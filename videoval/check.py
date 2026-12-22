"""Comparison of the executor's velocity with the validator's, and the decision thresholds.

Both velocities are reduced to sign bits of seeded random sums after two components are removed
that need no model: the part along the input latent and the per-channel mean. The statistic is the
number of bits that differ."""
import hashlib
import json
import struct
from dataclasses import asdict, dataclass

import numpy as np
import torch


def _signs(seed: bytes, step: int, shape, device):
    n = int(np.prod(shape))
    raw = hashlib.shake_256(seed + b"P" + struct.pack(">I", step)).digest(n)
    s = torch.from_numpy(np.frombuffer(raw, np.int8).copy()).reshape(shape).to(device)
    return s.ge(0).float().mul_(2).sub_(1)


def _clean(v, x):
    """v, x: [C, ...]. Remove the component of v along x and the per-channel mean."""
    v, x = v.float(), x.float()
    v = v - x * ((v * x).sum() / x.square().sum())
    return v - v.mean(dim=tuple(range(1, v.dim())), keepdim=True)


def compare(v_claimed, v_own, x, seed: bytes, step: int, bits: int = 4096) -> dict:
    """flips: differing sign bits out of `bits`; eps: relative L2 difference of the cleaned velocities."""
    return compare_parts([v_claimed], [v_own], [x], seed, step, bits)


def compare_parts(claimed, own, x, seed: bytes, step: int, bits: int = 4096) -> dict:
    """compare() for a latent of several parts, for example video rows and audio rows. Each argument
    is a list of [C, ...] tensors. Each part is cleaned by itself; all parts make one fingerprint."""
    a = torch.cat([_clean(c, xi).reshape(-1) for c, xi in zip(claimed, x)])
    b = torch.cat([_clean(o, xi).reshape(-1) for o, xi in zip(own, x)])
    signs = _signs(seed, step, (a.numel(),), a.device)
    n = a.numel() // bits * bits

    def sums(y):
        return (y * signs)[:n].reshape(-1, bits).sum(0)
    flips = int(((sums(a) > 0) != (sums(b) > 0)).sum())
    eps = float((a.double() - b.double()).norm() / b.double().norm())
    return dict(flips=flips, eps=eps)


@dataclass
class Thresholds:
    """Honest level of `flips` and the limit for one check.

    With `limits` the schedule has one limit for each of its bins (50 bins by default): a check of
    step k passes when flips <= the limit of its bin, and score = flips / that limit. The honest
    difference is large in the first and last steps and small in the middle, thus one limit for all
    steps is too high for most of them.

    Without `limits` (files of the first version): score = flips / (median of the part + 1), and a
    check passes when score <= limit.

    coef_slope and coef_floor are the limits of the link between a latent and the request noise
    (see flow.NOISE_COEF_SLOPE)."""
    bits: int
    parts: int
    median: list
    limit: float
    samples: int
    limits: list = None
    coef_slope: float = 0.8
    coef_floor: float = 0.01

    def _limit(self, k: int, steps: int) -> float:
        return max(1.0, self.limits[min(len(self.limits) - 1, k * len(self.limits) // steps)])

    def score(self, k: int, steps: int, flips: int) -> float:
        if self.limits:
            return flips / self._limit(k, steps)
        part = min(self.parts - 1, k * self.parts // steps)
        return flips / (self.median[part] + 1.0)

    def passes(self, k: int, steps: int, flips: int) -> bool:
        if self.limits:
            return flips <= self._limit(k, steps)
        return self.score(k, steps, flips) <= self.limit

    @classmethod
    def calibrate(cls, rows, bits: int = 4096, parts: int = 5, margin: float = 1.25, bins: int = 50, window: int = 2):
        """rows: honest checks as dicts with k, steps, flips. The limit of a bin is the largest honest
        value in that bin and in `window` bins on each side, times `margin`. With bins=0 the result
        has the first-version rule only."""
        median = []
        for p in range(parts):
            xs = sorted(r["flips"] for r in rows if min(parts - 1, r["k"] * parts // r["steps"]) == p)
            median.append(float(xs[len(xs) // 2]) if xs else 0.0)
        t = cls(bits, parts, median, 0.0, len(rows))
        t.limit = margin * max(t.score(r["k"], r["steps"], r["flips"]) for r in rows)
        if bins:
            bins = min(bins, min(r["steps"] for r in rows))
            by_bin = [[] for _ in range(bins)]
            for r in rows:
                by_bin[min(bins - 1, r["k"] * bins // r["steps"])].append(r["flips"])
            near = [[v for j in range(max(0, b - window), min(bins, b + window + 1)) for v in by_bin[j]] for b in range(bins)]
            if any(not v for v in near):
                raise ValueError("honest checks do not cover all parts of the schedule")
            t.limits = [round(margin * max(v), 2) for v in near]
        return t

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, text: str):
        return cls(**json.loads(text))
