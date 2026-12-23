"""The hash of a generation, the random selection of a step, and the messages between two nodes."""

import hashlib
import json
import struct


class Refused(ValueError):
    """Data from the other node is not correct."""


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def leaf(kind: str, index: int, *parts: bytes) -> bytes:
    h = hashlib.sha256(f"stepcheck/{kind}/{index}".encode())
    for p in parts:
        h.update(struct.pack(">Q", len(p)))
        h.update(p)
    return h.digest()


def root(header: dict, leaves: list) -> str:
    return hashlib.sha256(leaf("header", len(leaves), canonical(header)) + b"".join(leaves)).hexdigest()


def pick(root_hex: str, randomness: bytes, rounds: int) -> int:
    """The selected round. The randomness must not exist before the root is public."""
    h = hashlib.sha256(b"stepcheck/pick" + bytes.fromhex(root_hex) + randomness).digest()
    return int.from_bytes(h, "big") % rounds


def seed_of(request: dict) -> bytes:
    """The seed of the fingerprint maps. Both nodes can calculate it."""
    return hashlib.sha256(b"stepcheck/maps" + canonical(request)).digest()


def dumps(meta: dict, blobs: list) -> bytes:
    head = canonical(dict(meta=meta, sizes=[len(b) for b in blobs]))
    return struct.pack(">I", len(head)) + head + b"".join(blobs)


def loads(data: bytes) -> tuple:
    try:
        at = 4 + struct.unpack(">I", data[:4])[0]
        head, blobs = json.loads(data[4:at]), []
        for size in head["sizes"]:
            blobs.append(data[at : at + size])
            at += size
        if at != len(data) or min(head["sizes"], default=0) < 0:
            raise ValueError("wrong length")
        return head["meta"], blobs
    except Exception as e:
        raise Refused(f"the message is not readable: {e}"[:200]) from None
