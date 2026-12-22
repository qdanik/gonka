"""Limits for the check of one record, and the verdict.

The limits are data, not code: a file for each model, made by honest checks (scripts/calibrate.py).
The method is the same for all models."""
import hashlib
import json
from dataclasses import asdict, dataclass

BINS = 50


def pick_call(secret: bytes, request_id: str, calls: int) -> int:
    """The call that the validator repeats. The executor cannot know it before the commitment."""
    h = hashlib.sha256(b"videoval/call" + secret + request_id.encode()).digest()
    return int.from_bytes(h[:8], "big") % calls


@dataclass
class Limits:
    """error[b]: largest permitted relative difference of one call. link[b]: smallest permitted
    coefficient of the start noise. b is the position of the call in the generation."""
    error: list
    link: list
    samples: int

    @staticmethod
    def _bin(call: int, calls: int, bins: int) -> int:
        return min(bins - 1, call * bins // calls)

    def error_limit(self, call: int, calls: int) -> float:
        return self.error[self._bin(call, calls, len(self.error))]

    def link_limit(self, call: int, calls: int) -> float:
        return self.link[self._bin(call, calls, len(self.link))] if self.link else float("-inf")

    @classmethod
    def calibrate(cls, rows, margin: float = 1.25, link_part: float = 0.5, window: int = 2):
        """rows: honest checks as dicts with call, calls, error, link (or None). The honest level is
        high in the first and last calls and low between them, thus each position has its own limit:
        the largest honest value in `window` positions on each side, times margin."""
        bins = min(BINS, min(r["calls"] for r in rows))
        error, link = [[] for _ in range(bins)], [[] for _ in range(bins)]
        for r in rows:
            b = cls._bin(r["call"], r["calls"], bins)
            error[b].append(r["error"])
            if r.get("link") is not None:
                link[b].append(r["link"])

        def near(table, b):
            return [v for j in range(max(0, b - window), min(bins, b + window + 1)) for v in table[j]]
        if any(not near(error, b) for b in range(bins)):
            raise ValueError("the honest checks do not cover all parts of the generation")
        linked = all(near(link, b) for b in range(bins))
        return cls([round(margin * max(near(error, b)), 5) for b in range(bins)],
                   [round(link_part * min(near(link, b)), 5) for b in range(bins)] if linked else [], len(rows))

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, text: str):
        return cls(**json.loads(text))


def verdict(calls: int, count: int, errors: dict, links: list, limits: Limits = None):
    """(valid, reason) of a replay. calls: length of the record. count: calls that the engine made.
    valid is None when there are no limits for the model."""
    if count != calls:
        return False, "the record has more denoiser calls than the request needs"
    if limits is None:
        return None, "no limits for this model"
    for k, v in enumerate(links):
        if v < limits.link_limit(k, calls):
            return False, f"the latent at call {k} has no link to the noise of the request"
    for k, e in errors.items():
        if e > limits.error_limit(k, calls):
            return False, f"the output of call {k} differs from the model"
    return True, ""
