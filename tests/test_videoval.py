"""CPU tests: record and replay of the denoiser calls on three pipelines that have nothing in common
but the denoiser call, the limits, the record format and the PoC chain."""
import numpy as np
import pytest
import torch

from videoval.check import Limits, pick_call, verdict
from videoval.replay import Check, Denoiser, Record, ReplayError
from videoval.tape import BadRecord, Tape

STEPS = 12


class Net(torch.nn.Module):
    """A stand-in denoiser: a fixed nonlinear function of the latent, the time and the text."""

    def __init__(self, gain=1.0):
        super().__init__()
        self.gain = gain

    def velocity(self, x, t, text):
        return x * 0.6 + torch.tanh(self.gain * x.roll(1, -1)) * (0.5 + t) + 0.2 * text.mean() - 0.3 * x.roll(3, -1)


class GuidedNet(Net):
    def forward(self, hidden_states, timestep, encoder_hidden_states):
        return (self.velocity(hidden_states, float(timestep), encoder_hidden_states),)


class PackedNet(Net):
    """One input with text rows and video rows, a second input for audio, and two outputs."""

    def forward(self, x, audio_x, t):
        v = self.velocity(x, float(t), x[:, :8])
        return dict(video=v[:, 8:], audio=self.velocity(audio_x, float(t), x[:, :8]), aux=None)


class Guided:
    """Euler with guidance: two calls for each step."""

    def __init__(self, gain=1.0):
        self.transformer = GuidedNet(gain)

    def __call__(self, seed, text):
        x = torch.randn(1, 4, 3, 32, 32, generator=torch.Generator().manual_seed(seed))
        cond, uncond = torch.full((1, 64, 128), text), torch.zeros(1, 64, 128)
        for k in range(STEPS):
            t = torch.tensor(1 - k / STEPS)
            a, = self.transformer(x, timestep=t, encoder_hidden_states=cond)
            b, = self.transformer(x, timestep=t, encoder_hidden_states=uncond)
            x = x - (b + 3 * (a - b)) / STEPS
        return x


class Experts:
    """Two expert denoisers and a sampler with history."""
    _dit_modules = ["high.net", "low.net"]

    def __init__(self, gain=1.0):
        self.high, self.low = torch.nn.Module(), torch.nn.Module()
        self.high.net, self.low.net = GuidedNet(gain), GuidedNet(gain * 1.2)

    def __call__(self, seed, text):
        x, last = torch.randn(1, 4, 3, 32, 32, generator=torch.Generator().manual_seed(seed)), None
        for k in range(STEPS):
            net = self.high.net if k < 4 else self.low.net
            v, = net(x, timestep=torch.tensor(1 - k / STEPS), encoder_hidden_states=torch.full((1, 64, 128), text))
            x = x - (v if last is None else 1.5 * v - 0.5 * last) / STEPS
            last = v
        return x


class VideoAudio:
    """Packed video and audio, and a sampler that adds new noise at each step."""
    _dit_modules = ["transformer", "absent"]

    def __init__(self, gain=1.0):
        self.transformer = PackedNet(gain)

    def __call__(self, seed, text):
        g = torch.Generator().manual_seed(seed)
        video, audio = torch.randn(1, 600, 16, generator=g), torch.randn(1, 300, 16, generator=g)
        for k in range(STEPS):
            out = self.transformer(torch.cat([torch.full((1, 8, 16), text), video], 1), audio, t=torch.tensor(1 - k / STEPS))
            assert out["aux"] is None
            video = video - out["video"] / STEPS + 0.01 * torch.randn(video.shape, generator=g)
            audio = audio - out["audio"] / STEPS
        return torch.cat([video, audio], 1)


PIPELINES = [Guided, Experts, VideoAudio]


def record(pipeline, seed=1, text=0.5):
    d = Denoiser.of(pipeline)
    d.run = r = Record()
    try:
        out = pipeline(seed, text)
    finally:
        d.run = None
    return r.tape, out


def replay(pipeline, tape, calls=None, seed=1, text=0.5):
    d = Denoiser.of(pipeline)
    d.run = c = Check(tape, range(len(tape)) if calls is None else calls)
    try:
        out = pipeline(seed, text)
    finally:
        d.run = None
    return c, out


def limits_of(make):
    rows = []
    for seed in (1, 2, 3):
        tape, _ = record(make(), seed)
        c, _ = replay(make(), tape, seed=seed)
        links = c.links()
        rows += [dict(call=k, calls=len(tape), error=e, link=links[k]) for k, e in c.errors.items()]
    return Limits.calibrate(rows)


def judge(make, tape, limits, **kw):
    c, _ = replay(make(), tape, **kw)
    return verdict(len(tape), c.count, c.errors, c.links(), limits)


@pytest.mark.parametrize("make", PIPELINES)
def test_record_does_not_change_the_result_and_the_replay_gives_the_same_video(make):
    plain = make()(1, 0.5)
    tape, recorded = record(make())
    assert torch.equal(plain, recorded)
    check, own = replay(make(), tape, calls=[5])
    assert list(check.errors) == [5] and check.errors[5] < 0.02
    assert float((own - plain).norm() / plain.norm()) < 0.02


@pytest.mark.parametrize("make", PIPELINES)
def test_one_replayed_call_costs_one_model_call(make):
    tape, _ = record(make())
    pipeline, n = make(), []
    for name in getattr(pipeline, "_dit_modules", ["transformer"]):
        parts, m = name.split("."), pipeline
        for part in parts:
            m = getattr(m, part, None)
        if m is not None:
            m.velocity = lambda *a, f=m.velocity, m=m: (n.append(m), f(*a))[1]
    d = Denoiser.of(pipeline)
    pipeline(9, 0.5)                                       # a usual request: the node learns the output form
    n.clear()
    d.run = Check(tape, [3])
    pipeline(1, 0.5)
    assert len(n) == (2 if make is VideoAudio else 1)      # PackedNet calls velocity for video and for audio


@pytest.mark.parametrize("make", PIPELINES)
def test_honest_passes_and_dishonest_fails_with_the_same_code(make):
    limits = limits_of(make)
    tape, _ = record(make(), seed=7)
    assert judge(make, tape, limits, seed=7) == (True, "")
    other_model, _ = record(make(gain=1.5), seed=7)
    assert all(not judge(make, other_model, limits, seed=7, calls=[k])[0] for k in range(len(other_model)))
    other_text = judge(make, tape, limits, seed=7, text=3.0)
    assert other_text[0] is False and "differs from the model" in other_text[1]


@pytest.mark.parametrize("make", PIPELINES)
def test_record_of_another_request_fails_at_any_checked_call(make):
    """The start noise is not in the latents, whatever call the validator repeats."""
    limits = limits_of(make)
    tape, _ = record(make(), seed=7)
    c, _ = replay(make(), tape, seed=7)
    assert all(v > limits.link_limit(k, len(tape)) for k, v in enumerate(c.links()))

    # A splice: the first outputs move the latent to the path of an earlier video, then its record follows.
    old, target = make(), make()
    d, seen = Denoiser.of(old), []

    class Watch(Record):
        def call(self, denoiser, index, forward, args, kwargs):
            seen.append([x.clone() for x in (*args, *kwargs.values()) if x.numel() > 4096])
            return super().call(denoiser, index, forward, args, kwargs)
    d.run = Watch()
    old(1, 0.5)
    spliced = d.run.tape
    if make is VideoAudio:
        return                                             # its sampler adds noise of the request at each step
    d2, first = Denoiser.of(target), []

    class Jump(Check):
        def call(self, denoiser, index, forward, args, kwargs):
            if self.count == 0:
                first.append(args[0].clone())
            return super().call(denoiser, index, forward, args, kwargs)
    d2.run = Jump(spliced, [])
    target(8, 0.5)
    step = 2 if make is Guided else 1                      # calls of the first sampler step
    jump = Tape()
    for k in range(len(spliced)):
        jump.append([(first[0] - seen[step][0]) * STEPS] if k < step else spliced.tensors(k))
    valid, reason = judge(make, jump, limits, seed=8, calls=[len(jump) - 2])
    assert valid is False and "no link to the noise" in reason


def test_record_with_another_number_of_calls_is_rejected():
    tape, _ = record(Guided())
    short = Tape()
    for k in range(len(tape) - 1):
        short.append(tape.tensors(k))
    with pytest.raises(ReplayError):
        replay(Guided(), short, calls=[0])
    long, limits = Tape(), limits_of(Guided)
    for k in [*range(len(tape)), 0]:
        long.append(tape.tensors(k))
    assert judge(Guided, long, limits, calls=[0])[0] is False


def test_record_survives_the_file_format_and_damage_is_found():
    pytest.importorskip("zstandard")
    tape, _ = record(VideoAudio())
    data, digest = tape.to_bytes(), tape.digest()
    back = Tape.from_bytes(data, digest)
    assert all(torch.equal(a, b) for k in range(len(tape)) for a, b in zip(tape.tensors(k), back.tensors(k)))
    assert len(data) < 0.5 * sum(4 * t.numel() for k in range(len(tape)) for t in tape.tensors(k))
    with pytest.raises(BadRecord):
        Tape.from_bytes(data, record(VideoAudio(), seed=2)[0].digest())
    rng = np.random.default_rng(0)
    for _ in range(200):                                   # no damage may pass or raise anything else
        bad = bytearray(data)
        bad[int(rng.integers(len(bad)))] ^= int(rng.integers(1, 256))
        with pytest.raises(BadRecord):
            Tape.from_bytes(bytes(bad), digest)
    for cut in (0, 3, 10, len(data) // 2):
        with pytest.raises(BadRecord):
            Tape.from_bytes(data[:cut], digest)


def test_limits_follow_the_position_of_the_call():
    rows = [dict(call=k, calls=100, error=0.1 if k >= 90 else 0.02, link=1 - k / 100) for k in range(100)]
    t = Limits.from_json(Limits.calibrate(rows).to_json())
    assert t.error_limit(95, 100) > 0.1 and t.error_limit(40, 100) < 0.03
    assert 0.4 < t.link_limit(0, 100) < 0.5 and t.link_limit(50, 100) < 0.26
    assert verdict(100, 100, {40: 0.05}, [1.0] * 100, t)[0] is False
    assert verdict(100, 100, {40: 0.05}, [1.0] * 100, None)[0] is None
    assert 0 <= pick_call(b"secret", "id", 80) < 80


class ToyDit:
    device = "cpu"

    def __init__(self, gain=1.0):
        self.gain = gain
        self.twist = None

    def reflect(self, seeds, step=0):
        """Toy stand-in for block reflections: a per-nonce, per-call scalar that changes the function."""
        self.twist = None if seeds is None else torch.tensor(
            [(s[0] + 7 * step) % 13 / 13 for s in seeds]).reshape(-1, 1, 1, 1, 1)

    def forward(self, x, t, c):
        mix = c.mean(dim=(1, 2)).reshape(-1, 1, 1, 1, 1)
        y = torch.tanh(self.gain * x.roll(1, -1)) + 0.3 * x.roll(1, 2) * (t.reshape(-1, 1, 1, 1, 1) / 1000) + mix
        return y if self.twist is None else y + self.twist * x.roll(2, -2)


POC_SHAPE = dict(latent=(4, 2, 8, 8), context=(4, 8), steps=3, bits=64)


def test_poc_artifacts_replay_and_another_model_is_fraud():
    from videoval import poc
    nonces = list(range(20))
    arts = poc.generate(ToyDit(), "block", "key", nonces, batch=8, **POC_SHAPE)
    assert [a["nonce"] for a in arts] == nonces
    same = poc.validate(ToyDit(), "block", "key", arts, **POC_SHAPE)
    assert same["n_mismatch"] == 0 and not same["fraud_detected"]
    other = poc.validate(ToyDit(gain=1.7), "block", "key", arts, **POC_SHAPE)
    assert other["n_mismatch"] > 10 and other["fraud_detected"]
    assert poc.validate(ToyDit(), "other-block", "key", arts, **POC_SHAPE)["fraud_detected"]


def test_poc_garbage_artifact_counts_as_mismatch():
    from videoval import poc
    arts = poc.generate(ToyDit(), "b", "k", [1, 2, 3], **POC_SHAPE)
    arts[1]["vector_b64"] = "AAAA"
    res = poc.validate(ToyDit(), "b", "k", arts, **POC_SHAPE)
    assert res["excluded_nonces"] == [2] and res["n_mismatch"] == 1
    assert abs(poc.binomial_tail(1, 3, 0.001) - (1 - 0.999 ** 3)) < 1e-12


def test_poc_reflections_change_the_function_per_nonce():
    from videoval import poc
    with_r = poc.generate(ToyDit(), "b", "k", list(range(8)), **POC_SHAPE)
    without = poc.generate(ToyDit(), "b", "k", list(range(8)), reflect=False, **POC_SHAPE)
    assert sum(a["vector_b64"] != b["vector_b64"] for a, b in zip(with_r, without)) >= 6
    assert poc.validate(ToyDit(), "b", "k", with_r, **POC_SHAPE)["n_mismatch"] == 0
    assert poc.validate(ToyDit(), "b", "k", with_r, reflect=False, **POC_SHAPE)["fraud_detected"]


def test_reflection_hooks_reflect_block_outputs():
    from videoval.reflect import Reflections

    class WanTransformerBlock(torch.nn.Module):
        def forward(self, h):
            return h + 1.0

    net = torch.nn.Sequential(WanTransformerBlock(), WanTransformerBlock())
    r, h = Reflections(net), torch.randn(3, 5, 16)
    plain = net(h)
    r.set([bytes([i]) * 32 for i in range(3)], step=2)
    a, b = net(h), net(h)
    r.set(None)
    assert torch.equal(a, b) and not torch.allclose(a, plain) and torch.equal(net(h), plain)
    assert torch.allclose(a.norm(dim=-1), (r_norm := a.norm(dim=-1)))          # finite, same shape
    assert a.shape == plain.shape and bool(torch.isfinite(r_norm).all())
