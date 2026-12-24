"""The one point where the plugin stands in the engine: the call of the denoiser.

A round is a group of denoiser calls with the same latents: two calls with guidance, one call without it.
"""

import functools
import operator

import numpy as np
import torch
from torch.utils import _pytree as pytree

from .commit import Refused, seed_of
from .fingerprint import Fingerprint, fold, pack, rows

RAW, SHORT = 4096, 512  # numbers in a line, and in its short form for the chain
LARGE = 4096  # inputs with fewer values are times, sizes and masks
TEXT = 0.1  # the largest difference between the text embeddings of two nodes
FLOATS = (torch.float32, torch.bfloat16, torch.float16)  # latents, texts, outputs. MiniMax H3 has positions in float64


def _is_value(x) -> bool:
    return isinstance(x, torch.Tensor) and x.dtype in FLOATS


def _inputs(args, kwargs) -> dict:
    """The large float inputs of a call, by position or name."""
    return {str(n): x for n, x in [*enumerate(args), *kwargs.items()] if _is_value(x) and x.numel() >= LARGE}


def _mark(x):
    return tuple(x.shape), float(x.double().sum()), float(x.double().square().sum())


class Denoiser:
    """Gives the calls of the denoiser modules to `run`, a Record or a Replay. Without a run it changes nothing."""

    def __init__(self, pipeline):
        self.run, self.forms, modules = None, {}, []
        for name in getattr(pipeline, "_dit_modules", None) or ("transformer", "transformer_2"):
            try:
                modules.append(operator.attrgetter(name)(pipeline))
            except AttributeError:
                pass
        modules = [m for m in modules if isinstance(m, torch.nn.Module)]
        if not modules:
            raise ValueError("the pipeline has no denoiser module")
        for i, m in enumerate(modules):
            self._wrap(i, m)

    def _wrap(self, index, module):
        forward = module.forward

        @functools.wraps(forward)
        def call(*args, **kwargs):
            if self.run is None:
                return forward(*args, **kwargs)
            return self.run.call(self, index, forward, args, kwargs)

        module.__dict__["forward"] = call

    def values(self, index, out) -> list:
        """The float tensors of an output. Keeps the structure around them for build()."""
        leaves, tree = pytree.tree_flatten(out)
        self.forms[index] = tree, [None if _is_value(x) else x for x in leaves]
        return [x for x in leaves if _is_value(x)]

    def build(self, index, tensors):
        """An output of the denoiser with other tensors."""
        tree, leaves = self.forms[index]
        if sum(x is None for x in leaves) != len(tensors):
            raise Refused("the record has another number of outputs than the model")
        it = iter(tensors)
        return pytree.tree_unflatten([next(it) if x is None else x for x in leaves], tree)


class Record:
    """The executor: a normal generation, with a copy of the latents and a fingerprint of each output. It calls
    `before_call` with the number of the step before each call of the model."""

    def __init__(self, request: dict, before_call=lambda step: None):
        self.fp, self._calls, self._kept, self.before_call = Fingerprint(RAW, seed_of(request)), [], {}, before_call

    def call(self, denoiser, index, forward, args, kwargs):
        marks = {}
        for name, x in _inputs(args, kwargs).items():
            marks[name] = m = _mark(x)
            if m not in self._kept.setdefault(name, {}):
                self._kept[name][m] = x.detach().to("cpu", copy=True)
        self.before_call(max(map(len, self._kept.values()), default=0))
        out = forward(*args, **kwargs)
        values = denoiser.values(index, out)
        self._calls.append((marks, [list(v.shape) for v in values], [line for v in values for line in self.fp(v)]))
        return out

    def rounds(self) -> list:
        """One dictionary for each round: states by name, output shapes and texts for each call, lines."""
        n = len(self._calls)
        changed = {x: len({m.get(x) for m, _, _ in self._calls}) for x in self._kept}
        names = sorted(x for x, c in changed.items() if c > max(2, n // 4))  # a text input has one or two values
        if not names:
            raise ValueError("no input of the denoiser changes: too few steps, or an engine that is not supported")
        out, last = [], None
        for marks, shapes, lines in self._calls:
            now = tuple(marks.get(x) for x in names)
            if now != last:
                out.append(dict(states={x: self._kept[x][marks[x]] for x in names}, calls=[], texts=[], lines=[]))
                last = now
            out[-1]["calls"].append(shapes)
            out[-1]["texts"].append({x: self._kept[x][m] for x, m in marks.items() if x not in names})
            out[-1]["lines"] += lines
        return out


class Replay:
    """The validator: the same request on the same engine, but the model runs only in the selected round.

    In all other calls output number g is a tag: 1 on its own random positions, 0 on all others. The engine mixes the
    tags with its own guidance and sampler, and the latents that arrive at the selected round show the factor of each
    output. With these factors the lines of the executor give the line that its latents must have. The error is `chain`.
    """

    def __init__(self, opening):
        self.opening, self.fp = opening, Fingerprint(RAW, seed_of(opening.header["request"]))
        self.names, self.calls = opening.header["names"], opening.header["calls"]
        self.outputs = [shape for shapes in opening.rows for shape in shapes]  # rows of all outputs, in call order
        self.round, self.slot, self.tagged, self._last = -1, 0, 0, None
        self.answer, self.again, self.chain, self.start, self._tags = [], [], None, {}, {}

    def call(self, denoiser, index, forward, args, kwargs):
        inputs = _inputs(args, kwargs)
        if any(n not in inputs for n in self.names):
            raise Refused("the latents of the record are not an input of the model")
        latents = {n: inputs[n] for n in self.names}
        now = [_mark(x) for x in latents.values()]
        if now != self._last:
            if self.round >= 0 and self.slot < len(self.calls[self.round]):
                raise Refused("the executor made more denoiser calls than the engine needs")
            self.round, self.slot, self._last = self.round + 1, 0, now
            self._arrive(latents)
        if self.round >= len(self.calls) or self.slot >= len(self.calls[self.round]):
            raise Refused(f"the engine needs more denoiser calls than the executor made ({len(self.calls)} rounds)")
        shapes = self.calls[self.round][self.slot]
        if self.round == self.opening.k:
            texts = self._texts({n: x for n, x in inputs.items() if n not in latents})
            args, kwargs = _put(args, kwargs, {**texts, **self.opening.states})
            values = denoiser.values(index, forward(*args, **kwargs))
            if [list(v.shape) for v in values] != shapes:
                raise Refused("the outputs of the record do not have the shape of the outputs of the model")
            self.answer += [line for v in values for line in self.fp(v)]
            args, kwargs = _put(args, kwargs, {n: _nudge(x) for n, x in self.opening.states.items()})
            self.again += [line for v in denoiser.values(index, forward(*args, **kwargs)) for line in self.fp(v)]
        elif index not in denoiser.forms:
            denoiser.values(index, forward(*args, **kwargs))  # one call in a process, to learn the output structure
        like = next(iter(latents.values()))
        tags = [self._tag(s, like) for s in shapes]
        self.slot += 1
        return denoiser.build(index, tags)

    def _texts(self, mine: dict) -> dict:
        """The text embeddings of the executor for this call. Two GPU types encode the same prompt with a small
        difference. With the same embeddings only the denoiser makes the difference of the answers."""
        theirs = self.opening.texts[self.slot]
        if {n: x.shape for n, x in mine.items()} != {n: x.shape for n, x in theirs.items()}:
            raise Refused("the text of the record does not have the shape of the text of the request")
        for n, x in mine.items():
            if (theirs[n].to(x.device).double() - x.double()).norm() > TEXT * x.double().norm():
                raise Refused("the text of the record is not the text of the request")
        return theirs

    def result(self) -> bytes:
        """The lines of the selected round, after the last call of the engine."""
        if self.round != len(self.calls) - 1 or self.slot != len(self.calls[-1]):
            raise Refused(f"the engine needs {self.round + 1} rounds, the executor made {len(self.calls)}")
        a, b = np.stack(self.answer), np.stack(self.again)
        self.noise = (np.linalg.norm(a - b, axis=1) / np.linalg.norm(a, axis=1)).tolist()
        return pack(a)

    def _places(self, shape, device):
        """For each position of a row: the number of the output that has its tag there. Zero: no output."""
        if shape not in self._tags:
            total, g = self.outputs.count(shape), torch.Generator().manual_seed(len(self._tags) + 1)
            self._tags[shape] = torch.randint(0, total + 1, shape, generator=g, dtype=torch.int32).to(device), total
        return self._tags[shape]

    def _tag(self, shape, like):
        out = []
        for _ in range(shape[0] if len(shape) >= 3 else 1):
            row = self.outputs[self.tagged]
            self.tagged += 1
            out.append((self._places(row, like.device)[0] == self.outputs[: self.tagged].count(row)).to(like.dtype))
        return torch.stack(out).reshape(shape)

    def _used(self, start):
        """The positions of the latents in a row. MiniMax H3 puts them in a longer sequence with the text; all other
        positions are zero from the start."""
        if tuple(start.shape) in self.outputs:
            return torch.ones(len(start), dtype=torch.bool, device=start.device)
        return (start != 0).any(-1)

    def _arrive(self, latents: dict):
        states, k = self.opening.states, self.opening.k
        if any(states[n].shape != x.shape for n, x in latents.items()):
            raise Refused("a state of the record has another shape than the latents")
        if self.round == 0:
            self.start = {n: x.detach().clone() for n, x in latents.items()}
            if {tuple(s[self._used(s)].shape) for x in latents.values() for s in rows(x)} != set(self.outputs):
                raise Refused("the outputs of the record do not have the shape of the latents")
        if self.round != k:
            return
        lines, errors = [line for r in range(k) for line in self.opening.short[r]], []
        for n, x in latents.items():
            for row, start, theirs in zip(rows(x), rows(self.start[n]), rows(states[n].to(x.device))):
                used = self._used(start)
                if (theirs[~used] != row[~used]).any():
                    raise Refused("a state of the record has values outside the latents")
                row, start, theirs = row[used], start[used], theirs[used]
                shape = tuple(row.shape)
                mine = [line for line, s in zip(lines, self.outputs) if s == shape]
                own, factors = self._factors(shape, row, start, len(mine))
                want = own * self._line(start) + sum((c * v for c, v in zip(factors, mine)), np.zeros(SHORT))
                errors.append(np.linalg.norm(self._line(theirs) - want) / max(np.linalg.norm(want), 1e-30))
        self.chain = float(max(errors))

    def _line(self, row):
        return fold(self.fp(row[None])[0], SHORT)

    def _factors(self, shape, row, noise, used):
        """The factor of the start noise, and of each earlier output, in the latents that arrived."""
        where, total = self._places(shape, row.device)
        where, x, e = where.flatten().long(), row.flatten().double(), noise.flatten().double()
        free = where == 0
        own = float((x[free] * e[free]).sum() / e[free].square().sum())
        rest = torch.zeros(total + 1, dtype=torch.float64, device=x.device).index_add_(0, where, x - own * e)
        return own, (rest / torch.bincount(where, minlength=total + 1).clamp(min=1))[1 : used + 1].tolist()


def _nudge(x):
    """One value of 1000 gets another last bit of BF16. The change of the answer is the noise of the arithmetic."""
    y = x.clone()
    y.view(-1)[::997] *= 1 + 1 / 128
    return y


def _put(args, kwargs, states: dict):
    args, kwargs = list(args), dict(kwargs)
    for name, x in states.items():
        place, key = (args, int(name)) if name.isdigit() else (kwargs, name)
        place[key] = x.to(place[key].device, place[key].dtype)
    return args, kwargs
