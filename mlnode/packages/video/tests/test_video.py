"""One host records a generation, the other one checks one step of it. CPU, small random models."""

import os
import time

import numpy as np
import pytest
import torch
from diffusers import UniPCMultistepScheduler

from gonka_video import poc, poc_queue, store
from gonka_video.calls import Denoiser, Record, Replay
from gonka_video.commit import Refused, pick
from gonka_video.poc_models import Reflections
from gonka_video.record import Generation, Opening, save
from gonka_video.verdict import Limits, compare, decide, judge

STEPS = 12
REQUEST = dict(prompt="a red fox", seed=1)
TEXT = torch.randn(1, 8, 1024, generator=torch.Generator().manual_seed(3))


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
        x, text = torch.randn(1, 16, 3, 12, 16, generator=g), TEXT
        sampler = UniPCMultistepScheduler(prediction_type="flow_prediction", use_flow_sigmas=True, flow_shift=5.0)
        sampler.set_timesteps(STEPS)
        for i, t in enumerate(sampler.timesteps):
            yes, no = (call(hidden_states=x, timestep=t, text=e, step=i)[0] for e in (text, text + 1))
            x = sampler.step(no + 4 * (yes - no), t, x).prev_sample


class H3(torch.nn.Module):
    """One call for each step, two outputs, latents inside a longer sequence with the text, and positions."""

    def __init__(self):
        super().__init__()
        self.model = Model(96, 32)

    def transformer_call(self, x, audio_x, time, text, step, positions):
        return tuple(self.model([x[0, 20:148], audio_x[0, 148:]], time, text, step))

    def run(self, call, request):
        g = torch.Generator().manual_seed(request["seed"])
        x, audio, text = torch.zeros(1, 160, 96), torch.zeros(1, 160, 32), TEXT
        x[0, 20:148], audio[0, 148:] = torch.randn(128, 96, generator=g), torch.randn(12, 32, generator=g)
        for i in range(STEPS):
            video, sound = call(x, audio, torch.tensor(1 - i / STEPS), text, i, torch.arange(9000.0).double())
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
        self.steps = []
        self.pipeline.model.skip, record = skip, Record(commit, self.steps.append)
        self.run(record, request)
        rounds = record.rounds()
        if change:
            change(rounds)
        store.create(name, dict(mode="record", request=commit))
        save(name, commit, rounds)
        store.write(name, "video.mp4", b"video")
        return Generation(name)

    def check(self, g, k, request=REQUEST):
        rnd = next(b for b in (i.to_bytes(4, "big") for i in range(10_000)) if pick(g.root, b, g.rounds) == k)
        replay = Replay(Opening(g.open(rnd), g.root, request, rnd))
        self.run(replay, request)
        answer = replay.result()
        return judge(replay.opening, replay.chain, answer, replay.noise, g.reveal(rnd))


@pytest.mark.parametrize("k", [0, 5, STEPS - 1])
@pytest.mark.parametrize("family", [Wan, H3])
def test_honest_host_passes(family, k):
    numbers = Node(family).check(Node(family).record(), k)
    assert decide(numbers, Limits(difference=0.01, novelty=0.9, part=0.9, chain=0.01)) == []


@pytest.mark.parametrize("family", [Wan, H3])
def test_progress_has_each_step(family):
    node = Node(family)
    node.record()
    assert sorted(set(node.steps)) == list(range(1, STEPS + 1)) and node.steps == sorted(node.steps)


def test_checks_go_first_and_one_engine_gets_a_job():
    for name in ("first", "second", "check"):
        store.create(name, dict(mode="record", request=REQUEST))
        store.put(name, first=name == "check")
    store.remove("first")
    assert [store.take() for _ in range(3)] == ["check", "second", None]


def test_state_of_a_job(monkeypatch):
    store.create("job", dict(mode="record", request=REQUEST))
    store.put("job")
    assert store.state("job")["status"] == "queued"
    store.take()
    store.write("job", "progress", b"11 40")
    now = store.state("job")
    assert (now["status"], now["step"], now["steps"], now["progress"]) == ("in_progress", 11, 40, 25)
    monkeypatch.setattr(store, "SILENT", -1)
    assert store.state("job")["status"] == "failed"
    store.write("job", "result.json", b'{"status": "completed"}')
    assert store.state("job")["status"] == "completed"


def test_latents_are_deleted_before_the_video():
    def age(name, hours):
        os.utime(store.path("job", name), (time.time() - hours * 3600,) * 2)
        store.sweep()

    store.create("job", dict(mode="record", request=REQUEST))
    store.write("job", "state-0.bin", b"latents")
    store.write("job", "video.mp4", b"video")
    age("state-0.bin", store.KEEP_STATES_HOURS + 1)
    assert store.has("job", "video.mp4") and not store.has("job", "state-0.bin")
    age("job.json", store.KEEP_HOURS + 1)
    assert store.state("job") is None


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


def _other_text(rounds):
    for r in rounds:
        r["texts"].reverse()


def _no_text(rounds):
    for r in rounds:
        r["texts"] = [{} for _ in r["texts"]]


CHANGES = [_more_calls, _more_rows, _other_shape, _shape_with_text, _not_finite, _other_text, _no_text]


@pytest.mark.parametrize("change", [*CHANGES, list.pop, lambda r: r.append(r[-1])])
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
    numbers = compare([(1000, 96), (60, 32)], line, answer, [0.01, 0.01], [g.normal(size=(2, 4096))])
    assert numbers["novelty"] > 0.99 and numbers["difference"] > 0.5 and numbers["rounding"] == 0


def test_text_of_another_gpu_type_is_not_a_difference_of_the_model():
    """The encoder of the executor gives a text with other last bits. The validator takes this text for its own call."""

    class OtherGPU(Wan):
        def run(self, call, request):
            super().run(lambda text, **rest: call(text=text * (1 + 1e-3 * torch.sin(text * 99)), **rest), request)

    numbers = Node(Wan).check(Node(OtherGPU).record(), 5)
    assert numbers["difference"] < 1e-3 and numbers["rounding"] < 1


def test_rounding_shows_weights_with_less_precision():
    host = Node(Wan)
    for p in host.pipeline.model.parameters():
        p.data = (p * 1024).round() / 1024
    numbers = Node(Wan).check(host.record(), 5)
    assert decide(numbers, Limits(rounding=99)) == [] and len(decide(numbers, Limits())) == 1


class Block(torch.nn.Linear):
    pass


class PoCModel:
    device, poc_times, poc_latent, poc_text, poc_batch = "cpu", (1000.0, 500.0), (4, 2, 16, 16), (8, 16), 512

    def __init__(self):
        torch.manual_seed(3)
        self.block = Block(16, 16)
        self.reflections = Reflections([torch.nn.Sequential(self.block)], "Block")

    def forward(self, x, t, text, keys):
        self.reflections.keys = keys
        y = self.block(x.flatten(1, 2).flatten(1, 2)) * 9 + text.mean((1, 2))[:, None, None] + t / 1000
        return torch.sin(y).reshape(x.shape)


def test_poc_finds_artifacts_of_another_key(monkeypatch):
    stat = dict(dist_threshold=0.04, p_mismatch=0.001, fraud_threshold=0.01)
    artifacts = poc.generate(PoCModel(), "block", "key", list(range(6)))["artifacts"]
    monkeypatch.setattr(PoCModel, "poc_batch", 4)  # each node has its own batch
    good = poc.validate(PoCModel(), "block", "key", artifacts, **stat)
    bad = poc.validate(PoCModel(), "block", "other key", artifacts, **stat)
    assert (good["n_mismatch"], good["fraud_detected"]) == (0, False)
    assert (bad["n_mismatch"], bad["fraud_detected"]) == (6, True)


def test_poc_queue_does_tasks_first_and_mines_until_the_order_is_gone(monkeypatch):
    monkeypatch.setenv("GONKA_VIDEO_SECRET", "engine")
    monkeypatch.setattr(PoCModel, "poc_batch", 2)
    generate, seen = poc.generate, []

    def slow(model, block_hash, public_key, nonces):
        seen.append(nonces)
        if len(seen) == 3:
            poc_queue.take(poc_queue.ORDER)
        return generate(model, block_hash, public_key, nonces)

    monkeypatch.setattr(poc, "generate", slow)
    poc_queue.write(poc_queue.ORDER, dict(block_hash="block", public_key="key", start=1, step=10))
    poc_queue.write("1.task", dict(do="generate", block_hash="block", public_key="key", nonces=[7]))
    poc_queue.write("2.task", dict(do="unknown"))
    poc_queue.work(PoCModel())
    assert seen == [[7], [1, 11], [21, 31]]
    assert [a["nonce"] for a in poc_queue.take("1.done")["artifacts"]] == [7] and "error" in poc_queue.take("2.done")
    made = [a["nonce"] for name in poc_queue.names(".nonces") for a in poc_queue.take(name)["artifacts"]]
    assert made == [1, 11, 21, 31] and poc_queue.names() == []


def test_noise_is_the_same_on_all_devices():
    """These values come from SplitMix64 in plain integers."""
    mask, key, stream = (1 << 64) - 1, 0x0123456789ABCDEF, 5

    def mix(z):
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & mask
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & mask
        return z ^ (z >> 31)

    want = b"".join(mix((mix(key + stream) + i * 0x9E3779B97F4A7C15) & mask).to_bytes(8, "little") for i in (1, 2, 3))
    assert poc.noise(torch.tensor([key]), stream, (4, 5)).numpy().tobytes() == want[:20]
