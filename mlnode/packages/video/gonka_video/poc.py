"""Proof of compute on a video diffusion transformer.

One nonce is a chain of transformer calls on inputs that come from the nonce seed. The output of a call becomes sign
bits, and the next input depends on these bits, so the calls cannot run in parallel. The artifact is the bits of all
calls. A validator repeats the chain with the claimed bits and counts the bits that differ.
"""

import base64
import hashlib
import math
import struct

import numpy as np
import torch

STEPS = 4
BITS = 1024
BATCH = 8
ENCODING = dict(dtype="bits", calls=STEPS, bits=BITS)


def _seed(block_hash: str, public_key: str, nonce: int) -> bytes:
    return hashlib.sha256(f"videoval/poc/{block_hash}/{public_key}/{nonce}".encode()).digest()


def shake(seed: bytes, tag: bytes, index: int, shape, extra: bytes = b"") -> torch.Tensor:
    raw = hashlib.shake_256(seed + tag + struct.pack(">I", index) + extra).digest(math.prod(shape))
    return torch.from_numpy(np.frombuffer(raw, np.int8).copy()).reshape(shape)


def _scores(y, x, seeds, index):
    """[B, BITS] seeded sums of the output. The part along the input and the mean of each channel are removed."""
    y, x = y.float(), x.float()
    dims = tuple(range(1, y.dim()))
    y = y - x * ((y * x).sum(dims, keepdim=True) / x.square().sum(dims, keepdim=True))
    y = y - y.mean(dim=dims[1:], keepdim=True)
    signs = torch.stack([shake(s, b"P", index, y.shape[1:]) for s in seeds]).to(y.device).ge(0).float() * 2 - 1
    v = (y * signs).flatten(1)
    return v[:, : v.shape[1] // BITS * BITS].reshape(len(v), -1, BITS).sum(1)


def _pack(bits: torch.Tensor) -> bytes:
    return np.packbits(bits.cpu().numpy().astype(np.uint8)).tobytes()


@torch.inference_mode()
def chain(model, seeds, claimed=None):
    """The bits [B, STEPS, BITS] for a batch of nonce seeds, each call after the claimed bits if they are given."""

    def noise(tag, index, shape, extras):
        x = torch.stack([shake(s, tag, index, shape, e) for s, e in zip(seeds, extras)])
        return x.to(model.device).float() / 64

    empty, out = [b""] * len(seeds), []
    c, x = noise(b"C", 0, model.poc_context, empty), noise(b"X", 0, model.poc_latent, empty)
    try:
        for j in range(STEPS):
            t = torch.full((len(seeds),), 1000.0 - 1000 * j // STEPS, device=model.device)
            model.reflect(seeds, j)
            out.append((_scores(model.forward(x, t, c), x, seeds, j) > 0).cpu())
            last = out[-1] if claimed is None else claimed[:, j]
            x = noise(b"X", j + 1, model.poc_latent, [_pack(row) for row in last])
    finally:
        model.reflect(None, 0)
    return torch.stack(out, 1)


def _decode(text: str) -> torch.Tensor:
    bits = np.unpackbits(np.frombuffer(base64.b64decode(text), np.uint8))
    return torch.from_numpy(bits.reshape(STEPS, BITS).astype(bool))


def generate(model, block_hash: str, public_key: str, nonces: list, batch: int) -> list:
    out = []
    for i in range(0, len(nonces), batch):
        part = nonces[i : i + batch]
        bits = chain(model, [_seed(block_hash, public_key, n) for n in part])
        out += [dict(nonce=n, vector_b64=base64.b64encode(_pack(b.flatten())).decode()) for n, b in zip(part, bits)]
    return out


def _binomial_tail(k: int, n: int, p: float) -> float:
    """P(X >= k) for X ~ Binomial(n, p)."""
    if k <= 0:
        return 1.0
    log_c = [math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1) for i in range(k, n + 1)]
    return min(1.0, sum(math.exp(c + i * math.log(p) + (n - i) * math.log1p(-p)) for i, c in enumerate(log_c, k)))


def validate(
    model,
    block_hash: str,
    public_key: str,
    artifacts: list,
    batch: int,
    dist_threshold: float,
    p_mismatch: float,
    fraud_threshold: float,
) -> dict:
    """A nonce is a mismatch when one of its calls differs in more than `dist_threshold` of the bits. The verdict is a
    binomial test over the nonces."""
    claimed, mismatch = [], []
    for a in artifacts:
        try:
            claimed.append((a["nonce"], _decode(a["vector_b64"])))
        except ValueError:
            mismatch.append(a["nonce"])
    for i in range(0, len(claimed), batch):
        nonces, bits = zip(*claimed[i : i + batch])
        bits = torch.stack(bits)
        own = chain(model, [_seed(block_hash, public_key, n) for n in nonces], bits)
        worst = (own != bits).sum(2).amax(1).tolist()
        mismatch += [n for n, w in zip(nonces, worst) if w > dist_threshold * BITS]
    p_value = _binomial_tail(len(mismatch), len(artifacts), p_mismatch)
    return dict(
        n_total=len(artifacts),
        n_mismatch=len(mismatch),
        mismatch_nonces=mismatch,
        p_value=p_value,
        fraud_detected=p_value < fraud_threshold,
    )
