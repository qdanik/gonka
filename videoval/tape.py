"""A compact record of one generation: the model output of every step, rounded to a few bits.

The executor's sampler does not change. After each step the model output it used is rounded per
channel and added to the tape. The noise of the request and the tape let anyone replay the sampler
arithmetic, with no model call, and get the latent before any step to within the rounding.
"""
import numpy as np
import torch

CLIP = {12: 6.0, 10: 6.0, 8: 6.0, 6: 4.5, 5: 4.0, 4: 3.5}      # clip range of one channel, in units of its RMS


def encode(m: torch.Tensor, bits: int = 8) -> dict:
    """m: [C, ...], the model output of one step. Returns per-channel scales and integer codes."""
    q = 2 ** (bits - 1) - 1
    flat = m.float().reshape(m.shape[0], -1)
    scale = flat.square().mean(1).sqrt().clamp(min=1e-12) * (CLIP[bits] / q)
    codes = torch.round(flat / scale[:, None]).clamp(-q, q).to(torch.int8 if bits <= 8 else torch.int16).reshape(m.shape)
    return dict(bits=bits, scale=scale.cpu().numpy().astype("<f4"), codes=codes.cpu().numpy())


def decode(entry: dict, device="cpu") -> torch.Tensor:
    codes = torch.from_numpy(entry["codes"]).to(device).float()
    scale = torch.from_numpy(entry["scale"]).to(device)
    return codes * scale.view(-1, *([1] * (codes.dim() - 1)))


def fresh(scheduler, steps: int, device):
    """A new scheduler of the same configuration, ready for `steps` steps."""
    s = type(scheduler).from_config(scheduler.config)
    s.set_timesteps(steps, device=device)
    return s


class Replay:
    """Sampler arithmetic on recorded outputs: the latent before step 0, 1, 2, ..."""

    def __init__(self, scheduler, steps: int, noise: torch.Tensor):
        self.s = fresh(scheduler, steps, noise.device)
        self.x = noise.clone()
        self.k = 0

    def advance(self, entry: dict):
        m = decode(entry, self.x.device)[None]
        self.x = self.s.step(m, self.s.timesteps[self.k], self.x, return_dict=False)[0]
        self.k += 1
        return self.x


def entropy_bits(codes: np.ndarray) -> float:
    """Empirical entropy of the codes, bits per element."""
    _, counts = np.unique(codes.reshape(-1), return_counts=True)
    p = counts / counts.sum()
    return float(-(p * np.log2(p)).sum())
