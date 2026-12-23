"""Fingerprints: a tensor becomes a short line of signed sums. The map is linear."""

import hashlib
import math

import numpy as np
import torch

from .commit import Refused

MAX_VALUES = 1 << 27  # in one tensor that the other node describes
MAX_ROWS = 64


def rows(x: torch.Tensor) -> torch.Tensor:
    """Tensors with three or more axes have a batch axis, others are one row."""
    return x if x.ndim >= 3 else x[None]


def row_shapes(shape) -> list:
    """The shape of each row of a tensor. The shape can come from the other node."""
    s = tuple(shape)
    good = s and all(type(d) is int and d > 0 for d in s)
    if not good or math.prod(s) > MAX_VALUES or (len(s) >= 3 and s[0] > MAX_ROWS):
        raise Refused("wrong tensor shape")
    return [s[1:]] * s[0] if len(s) >= 3 else [s]


def _axes(shape):
    return [i for i in sorted(range(len(shape)), key=lambda i: -shape[i])[:3] if shape[i] > 1]


def groups(shape) -> int:
    """The parts of a row that have their own buckets: halves of the three largest axes."""
    return 2 ** len(_axes(shape))


class Fingerprint:
    def __init__(self, size: int, seed: bytes):
        self.size, self.seed, self._maps = size, seed, {}

    def _map(self, shape, device):
        key = (tuple(shape), str(device))
        if key not in self._maps:
            digest = hashlib.sha256(self.seed + repr((self.size, tuple(shape))).encode()).digest()
            gen = torch.Generator().manual_seed(int.from_bytes(digest[:7], "big"))
            part = torch.zeros(tuple(shape), dtype=torch.int64)
            for i in _axes(shape):
                view = [1] * len(shape)
                view[i] = shape[i]
                part = part * 2 + (torch.arange(shape[i]) >= (shape[i] + 1) // 2).view(view)
            width, n = self.size // groups(shape), math.prod(shape)
            bucket = part.flatten() * width + torch.randint(0, width, (n,), generator=gen)
            sign = torch.randint(0, 2, (n,), generator=gen) * 2 - 1
            self._maps[key] = bucket.to(device), sign.to(device, torch.float32)
        return self._maps[key]

    def __call__(self, x: torch.Tensor) -> np.ndarray:
        """One line for each row of x: float64, [rows, size]."""
        x = rows(x)
        bucket, sign = self._map(x.shape[1:], x.device)
        out = torch.zeros(x.shape[0], self.size, dtype=torch.float64, device=x.device)
        return out.index_add_(1, bucket, (x.detach().flatten(1).float() * sign).double()).cpu().numpy()


def fold(line: np.ndarray, size: int) -> np.ndarray:
    """A shorter line: sums of neighbor buckets."""
    return line.reshape(size, -1).sum(1)


def pack(lines: np.ndarray) -> bytes:
    """Half floats with one scale for each line."""
    lines = np.atleast_2d(lines)
    scale = np.maximum(np.abs(lines).max(1), 1e-30).astype("<f4")
    return scale.tobytes() + (lines / scale[:, None]).astype("<f2").tobytes()


def unpack(data: bytes, size: int) -> np.ndarray:
    count, rest = divmod(len(data), 4 + 2 * size)
    if rest or not count:
        raise Refused("wrong length of a fingerprint line")
    scale = np.frombuffer(data[: 4 * count], "<f4").astype(np.float64)
    lines = np.frombuffer(data[4 * count :], "<f2").reshape(count, size) * scale[:, None]
    if not np.isfinite(lines).all():
        raise Refused("a fingerprint line is not finite")
    return lines
