"""The record of one generation: what the denoiser returned at each call, rounded to 8 bits.

A record has one entry for each call, in the order of the calls. An entry holds the float tensors
of the output (one for most models, two for a video and audio model). The values are rounded in
blocks of 1024 with one scale for each block, thus the format needs no knowledge of channels or
layout. The commitment is a hash over the entries before compression.
"""
import hashlib
import json
import struct

import numpy as np
import torch

BLOCK = 1024
LEVELS = 127
MAX_VALUES = 1 << 28             # in one entry; larger claims are refused before allocation


class BadRecord(ValueError):
    """The bytes are not a valid record, or they do not agree with the commitment."""


def _blocks(shapes) -> int:
    return sum((int(np.prod(s, dtype=np.int64)) + BLOCK - 1) // BLOCK for s in shapes)


class Tape:
    def __init__(self):
        self.shapes, self.scales, self.codes = [], [], []

    def __len__(self):
        return len(self.shapes)

    def append(self, tensors):
        shapes, scales, codes = [], [], []
        for t in tensors:
            flat = t.detach().float().reshape(-1)
            flat = torch.nn.functional.pad(flat, (0, -flat.numel() % BLOCK)).reshape(-1, BLOCK)
            scale = flat.abs().amax(1).clamp(min=1e-12) / LEVELS
            shapes.append(list(t.shape))
            scales.append(scale.cpu())
            codes.append(torch.round(flat / scale[:, None]).to(torch.int8).cpu())
        self.shapes.append(shapes)
        self.scales.append(torch.cat(scales).numpy().astype("<f4"))
        self.codes.append(torch.cat(codes).numpy())

    def tensors(self, index: int, device="cpu") -> list:
        values = torch.from_numpy(self.codes[index]).to(device).float()
        values *= torch.from_numpy(self.scales[index]).to(device)[:, None]
        out, at = [], 0
        for shape in self.shapes[index]:
            n = int(np.prod(shape, dtype=np.int64))
            rows = (n + BLOCK - 1) // BLOCK
            out.append(values[at:at + rows].reshape(-1)[:n].reshape(shape))
            at += rows
        return out

    def digest(self) -> str:
        h = hashlib.sha256(b"videoval/tape/1")
        for shapes, scale, codes in zip(self.shapes, self.scales, self.codes):
            head = json.dumps(shapes, separators=(",", ":")).encode()
            h.update(struct.pack(">I", len(head)) + head)
            h.update(scale.tobytes())
            h.update(codes.tobytes())
        return h.hexdigest()

    # ------------------------------------------------------------------ file format
    def _predicted(self, index: int, lag: int):
        """The codes of an earlier entry in the scale of this entry."""
        ratio = self.scales[index - lag] / self.scales[index]
        return np.clip(np.rint(self.codes[index - lag] * ratio[:, None]), -LEVELS, LEVELS).astype(np.int8)

    def to_bytes(self) -> bytes:
        """Each entry is stored as the difference from the entry one or two calls before it (two
        calls: the same guidance row of the step before)."""
        import zstandard
        z = zstandard.ZstdCompressor(level=3)
        head, body = [], []
        for i, shapes in enumerate(self.shapes):
            best, lag = self.codes[i], 0
            for back in (1, 2):
                if back <= i and self.shapes[i - back] == shapes:
                    diff = self.codes[i] - self._predicted(i, back)          # int8, wraps around
                    if np.abs(diff[::16].astype(np.int16)).sum() < np.abs(best[::16].astype(np.int16)).sum():
                        best, lag = diff, back
            packed = self.scales[i].tobytes() + z.compress(best.tobytes())
            head.append(dict(shapes=shapes, lag=lag, size=len(packed)))
            body.append(packed)
        text = json.dumps(head, separators=(",", ":")).encode()
        return struct.pack(">I", len(text)) + text + b"".join(body)

    @classmethod
    def from_bytes(cls, data: bytes, digest: str = None):
        """Read a record that another node sent. Raises BadRecord."""
        import zstandard
        tape = cls()
        try:
            n = struct.unpack(">I", data[:4])[0]
            head, at = json.loads(data[4:4 + n]), 4 + n
            for i, e in enumerate(head):
                shapes, lag = [[int(d) for d in s] for s in e["shapes"]], int(e["lag"])
                rows = _blocks(shapes)
                if any(d < 1 for s in shapes for d in s) or not 0 < rows * BLOCK <= MAX_VALUES:
                    raise BadRecord("wrong tensor shape in the record")
                part = data[at:at + int(e["size"])]
                at += int(e["size"])
                scale, frame = np.frombuffer(part[:4 * rows], "<f4").copy(), part[4 * rows:]
                if scale.size != rows or not (np.isfinite(scale).all() and (scale > 0).all()):
                    raise BadRecord("wrong scale in the record")
                if zstandard.frame_content_size(frame) != rows * BLOCK:
                    raise BadRecord("wrong entry size in the record")
                codes = np.frombuffer(zstandard.ZstdDecompressor().decompress(frame), np.int8).reshape(rows, BLOCK)
                tape.shapes.append(shapes)
                tape.scales.append(scale)
                tape.codes.append(codes.copy())
                if lag:
                    if not 0 < lag <= min(i, 2) or tape.shapes[i - lag] != shapes:
                        raise BadRecord("wrong reference in the record")
                    tape.codes[i] = codes + tape._predicted(i, lag)
        except BadRecord:
            raise
        except Exception as e:  # noqa: BLE001
            raise BadRecord(f"the record is not readable: {e}") from None
        if digest is not None and tape.digest() != digest:
            raise BadRecord("the record does not agree with the commitment")
        return tape
