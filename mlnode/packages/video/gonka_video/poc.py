"""Proof of compute on a video diffusion transformer.

One nonce is a chain of transformer calls on small synthetic inputs that come from the nonce seed. The output of a call
becomes sign bits, and the next input depends on these bits, so the calls cannot run in parallel. The artifact is the
bits of all calls. A validator repeats the chain with the claimed bits and counts the bits that differ.
"""

import base64
import hashlib
import math

import numpy as np
import torch

BITS = 1024  # for each call
LATENT, TEXT, SIGNS, BLOCKS = 0, 1, 2, 3  # the streams of noise for one call


def _seed(block_hash: str, public_key: str, nonce: int) -> bytes:
    return hashlib.sha256(f"videoval/poc/{block_hash}/{public_key}/{nonce}".encode()).digest()


def _mix(x: torch.Tensor) -> torch.Tensor:
    """The last part of SplitMix64."""
    x = (x ^ (x >> 30 & 0x3FFFFFFFF)) * -0x40A7B892E31B1A47
    x = (x ^ (x >> 27 & 0x1FFFFFFFFF)) * -0x6B2FB644ECCEEE15
    return x ^ (x >> 31 & 0x1FFFFFFFF)


def noise(keys: torch.Tensor, stream: int, shape) -> torch.Tensor:
    """Int8 values for each 64-bit key. This is integer arithmetic, so all devices give the same values."""
    n = math.prod(shape)
    words = torch.arange(1, n // 8 + 2, device=keys.device) * -0x61C8864680B583EB
    return _mix(_mix(keys + stream)[:, None] + words).view(torch.int8)[:, :n].reshape(len(keys), *shape)


def _scores(y, x, signs):
    """[B, BITS] seeded sums of the output. The part along the input and the mean of each channel are removed."""
    y, x = y.float(), x.float()
    dims = tuple(range(1, y.dim()))
    y = y - x * ((y * x).sum(dims, keepdim=True) / x.square().sum(dims, keepdim=True))
    y = y - y.mean(dim=dims[1:], keepdim=True)
    v = (y * (signs.ge(0).float() * 2 - 1)).flatten(1)
    return v[:, : v.shape[1] // BITS * BITS].reshape(len(v), -1, BITS).sum(1)


@torch.inference_mode()
def chain(model, seeds: list, claimed=None) -> np.ndarray:
    """The bits [B, calls, BITS / 8] for a batch of nonce seeds, each call after the claimed bits if they are given."""
    out = []
    for j, t in enumerate(model.poc_times):
        keys = torch.frombuffer(bytearray(b"".join(s[:8] for s in seeds)), dtype=torch.int64).to(model.device)
        x, signs = noise(keys, LATENT, model.poc_latent).float() / 64, noise(keys, SIGNS, model.poc_latent)
        y = model.forward(x, t, noise(keys, TEXT, model.poc_text).float() / 64, keys)
        out.append(np.packbits((_scores(y, x, signs) > 0).cpu().numpy(), axis=1))
        last = out[-1] if claimed is None else claimed[:, j]
        seeds = [hashlib.sha256(s + row.tobytes()).digest() for s, row in zip(seeds, last)]
    return np.stack(out, 1)


def generate(model, block_hash: str, public_key: str, nonces: list) -> dict:
    out = []
    for i in range(0, len(nonces), model.poc_batch):
        part = nonces[i : i + model.poc_batch]
        bits = chain(model, [_seed(block_hash, public_key, n) for n in part])
        out += [dict(nonce=n, vector_b64=base64.b64encode(b.tobytes()).decode()) for n, b in zip(part, bits)]
    return dict(artifacts=out)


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
    dist_threshold: float | None,
    p_mismatch: float,
    fraud_threshold: float,
) -> dict:
    """A nonce is a mismatch when more than `dist_threshold` of its bits differ, None is the value of the model. The
    verdict is a binomial test over the nonces: a share of `p_mismatch` is normal."""
    limit = model.poc_threshold if dist_threshold is None else dist_threshold
    shape = (len(model.poc_times), BITS // 8)
    claimed, mismatch, distance = [], [], []
    for a in artifacts:
        try:
            claimed.append((a["nonce"], np.frombuffer(base64.b64decode(a["vector_b64"]), np.uint8).reshape(shape)))
        except ValueError:
            mismatch.append(a["nonce"])
    for i in range(0, len(claimed), model.poc_batch):
        nonces, bits = zip(*claimed[i : i + model.poc_batch])
        bits = np.stack(bits)
        own = chain(model, [_seed(block_hash, public_key, n) for n in nonces], bits)
        far = np.unpackbits(own ^ bits, axis=-1).mean(axis=(1, 2)).tolist()
        mismatch += [n for n, d in zip(nonces, far) if d > limit]
        distance += far
    p_value = _binomial_tail(len(mismatch), len(artifacts), p_mismatch)
    return dict(
        n_total=len(artifacts),
        n_mismatch=len(mismatch),
        mismatch_nonces=mismatch,
        mean_distance=sum(distance) / max(len(distance), 1),
        p_value=p_value,
        fraud_detected=p_value < fraud_threshold,
    )
