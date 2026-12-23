"""One host records a generation, the other one checks one step of it. CPU, small random models."""

import numpy as np
import pytest
import torch
from diffusers import UniPCMultistepScheduler

from gonka_video import poc, store
from gonka_video.calls import Denoiser, Record, Replay
from gonka_video.commit import Refused, pick
from gonka_video.poc_models import Reflections
from gonka_video.record import Generation, Opening, save
from gonka_video.verdict import Limits, compare, decide, judge

STEPS = 12
REQUEST = dict(prompt="a red fox", seed=1)


@pytest.fixture(autouse=True)
def folder(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "ROOT", str(tmp_path))
    with torch.inference_mode():
        yield


class Model(torch.nn.Module):
    """A smooth function of latents, time and text, with one output for each latent input. In the steps of `skip` it
    returns the line through its last two answers, as a host that does not run the model."""

    def __init__(self, *widths):
        super().__init__()
        g = torch.Generator().manual_seed(7)
        self.mix = torch.nn.ParameterList(torch.randn(w, w, generator=g) / w**0.5 for w in widths)
        self.skip, self.old = [], {}

    def forward(self, latents, time, text, step):
        out = []
        for x, m in zip(latents, self.mix):
            h = torch.tanh(x @ m * (1 + time) + text.mean() + torch.sin(3 * time))
            out.append(torch.sin(1.4 * h @ m.T + time) + 0.3 * x)
        last = self.old.setdefault(float(text.mean()), [])
        if step in self.skip:
            out = [2 * b - a for a, b in zip(last[-2], last[-1])]
        last.append(out)
        return out


class Wan(torch.nn.Module):
    """Two calls for each step (guidance) and a multistep sampler."""

    def __init__(self):
        super().__init__()
        self.model = Model(16)

    def transformer_call(self, hidden_states, timestep, text, step):
        x = hidden_states.movedim(1, -1)
        return (self.model([x], timestep / 1000, text, step)[0].movedim(-1, 1),)

    def run(self, call, request):
        g = torch.Generator().manual_seed(request["seed"])
        x, text = torch.randn(1, 16, 3, 12, 16, generator=g), torch.randn(1, 8, 1024, generator=g)
        sampler = UniPCMultistepScheduler(prediction_type="flow_prediction", use_flow_sigmas=True, flow_shift=5.0)
        sampler.set_timesteps(STEPS)
        for i, t in enumerate(sampler.timesteps):
            yes, no = (call(hidden_states=x, timestep=t, text=e, step=i)[0] for e in (text, text + 1))
            x = sampler.step(no + 4 * (yes - no), t, x).prev_sample


class H3(torch.nn.Module):
    """One call for each step, two outputs, and latents inside a longer sequence with the text."""

    def __init__(self):
        super().__init__()
        self.model = Model(96, 32)

    def transformer_call(self, x, audio_x, time, text, step):
        return tuple(self.model([x[0, 20:148], audio_x[0, 148:]], time, text, step))

    def run(self, call, request):
        g = torch.Generator().manual_seed(request["seed"])
        x, audio, text = torch.zeros(1, 160, 96), torch.zeros(1, 160, 32), torch.randn(1, 20, 1024, generator=g)
        x[0, 20:148], audio[0, 148:] = torch.randn(128, 96, generator=g), torch.randn(12, 32, generator=g)
        for i in range(STEPS):
            video, sound = call(x, audio, torch.tensor(1 - i / STEPS), text, i)
            x, audio = x.clone(), audio.clone()
            x[0, 20:148] -= video / STEPS
            audio[0, 148:] -= sound / STEPS


class Node:
    """A host or a validator with one of the pipelines."""

    def __init__(self, family):
        self.pipeline, self.transformer = family(), torch.nn.Module()
        self.transformer.forward = self.pipeline.transformer_call
        self.denoiser = Denoiser(self)

    def run(self, run, request):
        self.denoiser.run = run
        self.pipeline.run(self.transformer, request)

    def record(self, name="host", request=REQUEST, commit=REQUEST, skip=(), change=None):
        self.pipeline.model.skip, record = skip, Record(commit)
        self.run(record, request)
        rounds = record.rounds()
        if change:
            change(rounds)
        store.create(name)
        save(name, commit, rounds)
        store.write(name, "video.mp4", b"video")
        return Generation(name)

    def check(self, g, k, request=REQUEST):
        rnd = next(b for b in (i.to_bytes(4, "big") for i in range(10_000)) if pick(g.root, b, g.rounds) == k)
        replay = Replay(Opening(g.open(rnd), g.root, request, rnd))
        self.run(replay, request)
        return judge(replay.opening, replay.chain, replay.result(), g.reveal(rnd))


@pytest.mark.parametrize("k", [0, 5, STEPS - 1])
@pytest.mark.parametrize("family", [Wan, H3])
def test_honest_host_passes(family, k):
    numbers = Node(family).check(Node(family).record(), k)
    assert decide(numbers, Limits(difference=0.01, novelty=0.9, part=0.9, chain=0.01)) == []


@pytest.mark.parametrize("family", [Wan, H3])
def test_skipped_step_has_no_novelty(family):
    """The answer is near the true one, so only the novelty finds the host that does not run the model."""
    numbers = Node(family).check(Node(family).record(skip=[6]), 6)
    assert numbers["difference"] < 0.1 and numbers["chain"] < 0.01
    assert numbers["novelty"] < 0.1


def test_other_start_noise_breaks_the_chain():
    numbers = Node(Wan).check(Node(Wan).record(request=dict(REQUEST, seed=2)), 5)
    assert numbers["chain"] > 0.1


def _more_calls(rounds):
    rounds[2]["calls"].append(rounds[2]["calls"][0])
    rounds[2]["lines"].append(rounds[2]["lines"][0])


def _more_rows(rounds):
    rounds[4]["lines"].append(rounds[4]["lines"][0])


def _other_shape(rounds):
    for r in rounds:
        r["calls"] = [[[1, 16, 3, 12, 1]] for _ in r["calls"]]


def _shape_with_text(rounds):
    rounds[1]["calls"][0][0][0] = "1"


def _not_finite(rounds):
    rounds[5]["states"]["hidden_states"][0, 0, 0, 0, 0] = float("nan")


@pytest.mark.parametrize(
    "change",
    [_more_calls, _more_rows, _other_shape, _shape_with_text, _not_finite, list.pop, lambda r: r.append(r[-1])],
)
def test_wrong_record_is_refused(change):
    """A host can put any data under its root. The check must refuse it, not stop with an error."""
    with pytest.raises(Refused):
        Node(Wan).check(Node(Wan).record(change=change), 5)


def test_message_must_agree_with_the_commitment():
    g, rnd = Node(Wan).record(), bytes(4)
    data = g.open(rnd)
    Opening(data, g.root, REQUEST, rnd)
    middle = len(data) // 2
    changed = data[:middle] + bytes([data[middle] ^ 1]) + data[middle + 1 :]
    for args in ((changed, g.root, REQUEST), (data, "0" * 64, REQUEST), (data, g.root, dict(REQUEST, prompt="a dog"))):
        with pytest.raises(Refused):
            Opening(*args, rnd)


def test_small_output_counts_only_for_the_difference():
    """The audio of MiniMax H3 has 2% of the values, and its novelty is not stable between honest hosts."""
    g = np.random.default_rng(1)
    line = g.normal(size=(2, 4096))
    answer = np.stack([line[0], line[1] + g.normal(size=4096)])
    numbers = compare([(1000, 96), (60, 32)], line, answer, [g.normal(size=(2, 4096))])
    assert numbers["novelty"] > 0.99 and numbers["difference"] > 0.5


class Block(torch.nn.Linear):
    pass


class PoCModel:
    device, poc_latent, poc_context = "cpu", (4, 2, 16, 16), (8, 16)

    def __init__(self):
        torch.manual_seed(3)
        self.block = Block(16, 16)
        self.reflect = Reflections([torch.nn.Sequential(self.block)], "Block").set

    def forward(self, x, t, c):
        return torch.sin(self.block(x.flatten(1, 2).flatten(1, 2)) * 9 + c.mean((1, 2))[:, None, None]).reshape(x.shape)


def test_poc_finds_artifacts_of_another_key():
    stat = dict(dist_threshold=0.04, p_mismatch=0.001, fraud_threshold=0.01)
    artifacts = poc.generate(PoCModel(), "block", "key", list(range(6)), 4)
    good = poc.validate(PoCModel(), "block", "key", artifacts, 3, **stat)
    bad = poc.validate(PoCModel(), "block", "other key", artifacts, 3, **stat)
    assert (good["n_mismatch"], good["fraud_detected"]) == (0, False)
    assert (bad["n_mismatch"], bad["fraud_detected"]) == (6, True)
