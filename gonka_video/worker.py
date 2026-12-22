"""Worker extension for vLLM-Omni diffusion workers.

    vllm serve MODEL --omni --worker-extension-cls gonka_video.worker.VideoWorkerExtension

Inference and its validation use the usual request path of the engine. A request of the video node
has an order in `extra_params`; execute_model() takes it out and puts a Record or a Check on the
denoiser calls while the engine runs the request. There is no code for a specific model here.

The gv_poc_* methods are called with collective_rpc.
"""
import contextlib
import os
import threading

from videoval import poc
from videoval.check import Limits, verdict
from videoval.replay import Check, Denoiser, Record, ReplayError
from videoval.tape import BadRecord, Tape

from . import store

ORDER = "gonka"


def take_order(req):
    """The order of the video node in a request, removed from it. None for a usual request."""
    args = getattr(getattr(req, "sampling_params", None), "extra_args", None) or {}
    order = args.pop(ORDER, None)
    return order if isinstance(order, dict) and order.get("key") == os.environ.get("GONKA_VIDEO_SECRET") else None


def fingerprint(pipeline, denoiser) -> str:
    """Name of the limits file: the pipeline class and the number of denoiser parameters."""
    size = sum(p.numel() for m in denoiser.modules for p in m.parameters())
    return f"{type(pipeline).__name__}-{size}"


def load_limits(name: str):
    """GONKA_VIDEO_LIMITS is one file, or a folder with <fingerprint>.json files."""
    path = os.environ.get("GONKA_VIDEO_LIMITS") or os.path.join(os.path.dirname(__file__), "limits")
    if os.path.isdir(path):
        path = os.path.join(path, name + ".json")
    return Limits.from_json(open(path).read()) if os.path.isfile(path) else None


class VideoWorkerExtension:
    # ------------------------------------------------------------------ inference and validation
    def execute_model(self, req, *args, **kwargs):
        order = take_order(req)
        if order is None:
            return super().execute_model(req, *args, **kwargs)
        denoiser = getattr(self, "_gv_denoiser", None)
        if denoiser is None:
            denoiser = self._gv_denoiser = Denoiser.of(self.model_runner.pipeline)
            self._gv_name = fingerprint(self.model_runner.pipeline, denoiser)
        # The start noise must not depend on the GPU type.
        req.sampling_params.generator_device = "cpu"
        run = self._gv_record if order["mode"] == "record" else self._gv_check
        return run(order, denoiser, lambda: super(VideoWorkerExtension, self).execute_model(req, *args, **kwargs))

    def _gv_record(self, order, denoiser, execute):
        denoiser.run = record = Record()
        try:
            out = execute()
        finally:
            denoiser.run = None
        tape = record.tape
        store.write_json(order["id"], "tape.json", dict(digest=tape.digest(), calls=len(tape), model=self._gv_name))
        threading.Thread(target=lambda: store.write(order["id"], "tape.bin", tape.to_bytes())).start()
        return out

    def _gv_check(self, order, denoiser, execute):
        from vllm_omni.errors import OmniClientError

        def fail(reason):
            store.write_json(order["id"], "check.json", dict(valid=False, reason=reason, model=self._gv_name))
            return OmniClientError(reason)
        try:
            tape = Tape.from_bytes(store.read(order["id"], "tape.bin"), order["digest"])
        except BadRecord as e:
            raise fail(str(e)) from None
        if len(tape) != order["calls"]:
            raise fail("the record does not agree with the commitment")
        calls = range(len(tape)) if order["check"] == "all" else [order["check"]]
        denoiser.run = check = Check(tape, calls)
        try:
            out = execute()
        except ReplayError as e:
            raise fail(str(e)) from None
        finally:
            denoiser.run = None
        links = check.links()
        valid, reason = verdict(len(tape), check.count, check.errors, links, load_limits(self._gv_name))
        store.write_json(order["id"], "check.json", dict(
            valid=valid, reason=reason, model=self._gv_name,
            rows=[dict(call=k, calls=len(tape), error=round(e, 6), link=round(links[k], 6) if links else None)
                  for k, e in sorted(check.errors.items())]))
        return out

    # ------------------------------------------------------------------ PoC
    @contextlib.contextmanager
    def _gv_poc(self):
        """The PoC model, in the forward context that the model runner sets around its own calls."""
        from vllm_omni.diffusion.forward_context import set_forward_context

        from .poc_models import poc_model
        runner = self.model_runner
        if getattr(self, "_gv_poc_model", None) is None:
            self._gv_poc_model = poc_model(runner.pipeline)
        with set_forward_context(vllm_config=runner.vllm_config, omni_diffusion_config=runner.od_config):
            yield self._gv_poc_model

    def gv_poc_generate(self, block_hash: str, public_key: str, nonces: list, batch: int) -> dict:
        with self._gv_poc() as model:
            return dict(artifacts=poc.generate(model, block_hash, public_key, nonces, batch or poc.BATCH))

    def gv_poc_validate(self, block_hash: str, public_key: str, artifacts: list, batch: int, stat: dict) -> dict:
        with self._gv_poc() as model:
            return poc.validate(model, block_hash, public_key, artifacts, batch or poc.BATCH, **stat)

    def gv_poc_selftest(self) -> dict:
        """The bits of one nonce with block reflections, without them, and with them again. The
        first two must differ (the reflections change the function); the first and the last must
        be equal on one node."""
        with self._gv_poc() as model:
            seed = [poc.nonce_seed("selftest", "selftest", 0)]
            first, _ = poc.chain(model, seed, reflect=True)
            plain, _ = poc.chain(model, seed, reflect=False)
            again, _ = poc.chain(model, seed, reflect=True)
            r = getattr(model, "_reflections", None)
            return dict(model=type(model).__name__, reflected_blocks=len(r.blocks) if r is not None else 0,
                        bits=int(first.numel()), differ_without_reflections=int((first != plain).sum()),
                        differ_on_repeat=int((first != again).sum()))
