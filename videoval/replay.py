"""Record and replay of the denoiser calls of a diffusion pipeline, for any model.

The engine generates a video with its own code: text encoder, noise from the request seed, noise
schedule, guidance, sampler, decode. All models go through one common point, the call of the
denoiser. This module stands only at that point.

Executor: `Record` keeps what each call returned. The generation does not change.
Validator: runs the same request on its own engine with `Check`. The calls return the values of the
record and cost nothing, except the chosen calls: these run on the model of the validator, and the
two results are compared. This is the method of the check for language models, where the validator
runs the same request with the tokens of the executor.
"""
import functools
import operator

import torch
from torch.utils import _pytree as pytree

from .tape import Tape

LARGE = 4096                    # inputs with fewer values are times, sizes and masks


def _is_value(x) -> bool:
    return isinstance(x, torch.Tensor) and x.is_floating_point()


class Denoiser:
    """Takes the calls of the denoiser modules of one pipeline. With no active run it does nothing."""

    def __init__(self, modules):
        self.modules = [m for m in modules if isinstance(m, torch.nn.Module)]
        if not self.modules:
            raise ValueError("the pipeline has no denoiser module")
        self.run = None
        self.forms = {}         # module index -> structure of the output: (tree, leaves without values)
        for i, m in enumerate(self.modules):
            self._wrap(i, m)

    @classmethod
    def of(cls, pipeline):
        """vLLM-Omni pipelines name their denoiser modules in `_dit_modules`."""
        names = getattr(pipeline, "_dit_modules", None) or ("transformer", "transformer_2")
        found = []
        for name in names:
            try:
                found.append(operator.attrgetter(name)(pipeline))
            except AttributeError:
                pass
        return cls(found)

    def _wrap(self, index, module):
        forward = module.forward

        @functools.wraps(forward)
        def call(*args, **kwargs):
            if self.run is not None:
                return self.run.call(self, index, forward, args, kwargs)
            out = forward(*args, **kwargs)
            if index not in self.forms:
                self.values(index, out)
            return out
        module.forward = call

    def values(self, index, out) -> list:
        """The float tensors of an output. Keeps the structure around them for rebuild()."""
        leaves, tree = pytree.tree_flatten(out)
        self.forms[index] = (tree, [x.dtype if _is_value(x) else x for x in leaves])
        return [x for x in leaves if _is_value(x)]

    def rebuild(self, index, values):
        tree, leaves = self.forms[index]
        if sum(isinstance(x, torch.dtype) for x in leaves) != len(values):
            raise ReplayError("the record has a different number of tensors than the model")
        it = iter(values)
        return pytree.tree_unflatten([next(it).to(x) if isinstance(x, torch.dtype) else x for x in leaves], tree)


class ReplayError(ValueError):
    """The record does not fit the request."""


class Record:
    def __init__(self):
        self.tape = Tape()

    def call(self, denoiser, index, forward, args, kwargs):
        out = forward(*args, **kwargs)
        self.tape.append(denoiser.values(index, out))
        return out


def relative_error(claimed, own) -> float:
    """Largest relative difference over the tensors of one output: |claimed - own| / |own|."""
    if [list(a.shape) for a in claimed] != [list(b.shape) for b in own]:
        return float("inf")
    worst = 0.0
    for a, b in zip(claimed, own):
        b = b.float()
        e = float((a.float() - b).double().norm() / b.double().norm().clamp(min=1e-30))
        worst = max(worst, e if e == e else float("inf"))
    return worst


class Check:
    def __init__(self, tape, calls):
        """calls: the call numbers that the model of the validator repeats."""
        self.tape, self.calls = tape, set(calls)
        self.count, self.errors = 0, {}
        self._first, self._track = {}, {}

    def call(self, denoiser, index, forward, args, kwargs):
        k = self.count
        self.count += 1
        if k >= len(self.tape):
            raise ReplayError("the request needs more denoiser calls than the record has")
        self._follow(k, args, kwargs)
        own = None
        if k in self.calls or index not in denoiser.forms:
            own = denoiser.values(index, forward(*args, **kwargs))
        device = next((x.device for x in pytree.tree_leaves((args, kwargs)) if _is_value(x)), "cpu")
        claimed = self.tape.tensors(k, device)
        if k in self.calls:
            self.errors[k] = relative_error(claimed, own)
        return denoiser.rebuild(index, claimed)

    def _follow(self, k, args, kwargs):
        """How much of the start noise is in the inputs of this call: the regression coefficient of
        each large input on the same input of the first call."""
        for name, x in [*enumerate(args), *kwargs.items()]:
            if not _is_value(x) or x.numel() < LARGE:
                continue
            x = x.detach().float()
            first = self._first.setdefault(name, x.clone())
            if first.shape != x.shape:
                continue
            self._track.setdefault(name, []).append(
                (k, float((x.double() * first).sum()), float((first.double() ** 2).sum()), float(x.double().sum())))

    def links(self) -> list:
        """One coefficient for each call. The latent is found by its behavior: it is an input that is
        new at most calls. A text input has one or two values, thus it does not count."""
        latents = [t for t in self._track.values()
                   if len(t) == self.count and len({s for *_, s in t}) > max(2, self.count // 4)]
        if not latents:
            return []
        return [sum(t[k][1] for t in latents) / sum(t[k][2] for t in latents) for k in range(self.count)]
