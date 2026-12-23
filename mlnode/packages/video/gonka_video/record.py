"""What the executor keeps of one generation, and the two messages that it sends to a validator."""

import hashlib
import math
import secrets

import numpy as np
import torch
import zstandard

from . import store
from .calls import RAW, SHORT
from .commit import Refused, canonical, dumps, leaf, loads, pick, root
from .fingerprint import fold, pack, row_shapes, unpack
from .verdict import window

DTYPES = {str(d)[6:]: d for d in (torch.float32, torch.bfloat16, torch.float16)}


def _squeeze(data: bytes, spec: dict) -> bytes:
    """The bytes of a tensor, sorted by their place in the number, then zstd."""
    planes = np.frombuffer(data, np.uint8).reshape(-1, DTYPES[spec["dtype"]].itemsize).T
    return zstandard.ZstdCompressor(level=3).compress(planes.tobytes())


def _expand(data: bytes, spec: dict) -> bytes:
    width = DTYPES[spec["dtype"]].itemsize
    size = width * sum(math.prod(s) for s in row_shapes(spec["shape"]))
    if zstandard.frame_content_size(data) != size:
        raise Refused("wrong size of a state")
    planes = np.frombuffer(zstandard.ZstdDecompressor().decompress(data, max_output_size=size), np.uint8)
    return planes.reshape(width, -1).T.tobytes()


def save(item: str, request: dict, rounds: list):
    """Writes a generation to the store: its lines, and one file for the states of each round."""
    first, lines, leaves = rounds[0]["states"], [], []
    names = sorted(first)
    for r, now in enumerate(rounds):
        states = [now["states"][n].contiguous().flatten().view(torch.uint8).numpy().tobytes() for n in names]
        store.write(item, f"state-{r}.bin", dumps({}, states))
        leaves.append(leaf("state", r, *states).hex())
        lines += [pack(np.stack(now["lines"])), pack(np.stack([fold(v, SHORT) for v in now["lines"]]))]
    header = dict(
        request=request,
        names=names,
        states={n: dict(shape=list(first[n].shape), dtype=str(first[n].dtype)[6:]) for n in names},
        calls=[r["calls"] for r in rounds],
    )
    store.write(item, "lines.bin", dumps(dict(header=header, leaves=leaves, secret=secrets.token_hex(32)), lines))


class Generation:
    """The executor side of the protocol for one stored generation. The store must also have the file for the user."""

    def __init__(self, item: str):
        meta, lines = loads(store.read(item, "lines.bin"))
        self.item, self.secret, self.rounds = item, bytes.fromhex(meta["secret"]), len(meta["leaves"])
        self.header = dict(meta["header"], video=hashlib.sha256(store.read(item, "video.mp4")).hexdigest())
        self.raw = [self._salt("raw", r) + line for r, line in enumerate(lines[::2])]
        self.short = [self._salt("short", r) + line for r, line in enumerate(lines[1::2])]
        self.leaves = []
        for r, state in enumerate(meta["leaves"]):
            self.leaves += [bytes.fromhex(state), leaf("raw", r, self.raw[r]), leaf("short", r, self.short[r])]
        self.root = root(self.header, self.leaves)

    def _salt(self, kind, r):
        """The leaf of a closed line must not help to guess the line."""
        return hashlib.sha256(self.secret + f"{kind}/{r}".encode()).digest()[:16]

    def open(self, randomness: bytes) -> bytes:
        """The states of the selected round, the lines near it, and the short lines of all rounds before it.
        The other states are not necessary after this call, thus it deletes them."""
        k = pick(self.root, randomness, self.rounds)
        _, states = loads(store.read(self.item, f"state-{k}.bin"))
        states = [_squeeze(s, self.header["states"][n]) for n, s in zip(self.header["names"], states)]
        near = [self.raw[r] for r in window(k, self.rounds)]
        store.keep_state(self.item, k)
        return dumps(dict(k=k, header=self.header), [b"".join(self.leaves), *states, *near, *self.short[:k]])

    def reveal(self, randomness: bytes) -> bytes:
        """The closed line of the selected round. The validator must publish its answer first."""
        k = pick(self.root, randomness, self.rounds)
        return dumps(dict(k=k), [self.raw[k]])


class Opening:
    """The message of the executor for the selected round. The constructor makes sure that it agrees with the root."""

    def __init__(self, data: bytes, key: str, request: dict, randomness: bytes):
        try:
            self._read(*loads(data), key, request, randomness)
        except Refused:
            raise
        except Exception as e:
            raise Refused(f"the opening is not readable: {type(e).__name__}: {e}"[:200]) from None

    def _read(self, meta, blobs, key, request, randomness):
        self.header = h = meta["header"]
        self.leaves = [blobs[0][i : i + 32] for i in range(0, len(blobs[0]), 32)]
        n, names = len(h["calls"]), h["names"]
        if not n or len(self.leaves) != 3 * n or root(h, self.leaves) != key:
            raise Refused("the opening does not agree with the root")
        if canonical(h["request"]) != canonical(request):
            raise Refused("the commitment is for another request")
        self.k = k = pick(key, randomness, n)
        near, at = window(k, n), 1 + len(names)
        if meta["k"] != k or len(blobs) != at + len(near) + k:
            raise Refused("the opening is for another round")
        self.rows = [[row for call in calls for shape in call for row in row_shapes(shape)] for calls in h["calls"]]
        states = [_expand(b, h["states"][n]) for n, b in zip(names, blobs[1:at])]
        if leaf("state", k, *states) != self.leaves[3 * k]:
            raise Refused("a state does not agree with the root")
        self.states = {n: self._tensor(b, h["states"][n]) for n, b in zip(names, states)}
        self.near = {r: self._line("raw", r, blob, RAW) for r, blob in zip(near, blobs[at:])}
        self.short = [self._line("short", r, blob, SHORT) for r, blob in enumerate(blobs[at + len(near) :])]

    def _tensor(self, data, spec):
        x = torch.frombuffer(bytearray(data), dtype=DTYPES[spec["dtype"]]).reshape(spec["shape"])
        if not x.isfinite().all():
            raise Refused("a state is not finite")
        return x

    def _line(self, kind, r, blob, size):
        if leaf(kind, r, blob) != self.leaves[3 * r + ("raw", "short").index(kind) + 1]:
            raise Refused(f"the {kind} line of round {r} does not agree with the root")
        lines = unpack(blob[16:], size)
        if len(lines) != len(self.rows[r]):
            raise Refused(f"the {kind} line of round {r} does not have one row for each output")
        return lines

    def close(self, data: bytes) -> np.ndarray:
        """The line of the selected round, after the answer of the validator."""
        meta, blobs = loads(data)
        if len(blobs) != 1:
            raise Refused("wrong reveal message")
        return self._line("raw", self.k, blobs[0], RAW)
