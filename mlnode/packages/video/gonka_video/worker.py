"""Worker extension for vLLM-Omni diffusion workers.

A request of the video node has an order in `extra_params`. execute_model() takes it out and puts a Record or a Replay
on the denoiser calls while the engine runs the request. The gv_* methods are called with collective_rpc.
"""

import contextlib
import json
import os

import torch

from . import poc_queue, store
from .calls import Denoiser, Record, Replay
from .commit import Refused
from .record import Opening, save

ORDER = "gonka"


class Finished(Exception):
    """All rounds of a check happened. The decoder is not necessary."""


def take_order(req):
    """The order of the video node in a request, removed from it. None for a usual request."""
    args = getattr(getattr(req, "sampling_params", None), "extra_args", None) or {}
    order = args.pop(ORDER, None)
    return order if isinstance(order, dict) and order.get("key") == os.environ["GONKA_VIDEO_SECRET"] else None


class VideoWorkerExtension:
    def execute_model(self, req, *args, **kwargs):
        self._gv_prepare()
        order = take_order(req)
        if order is None:
            return super().execute_model(req, *args, **kwargs)
        req.sampling_params.generator_device = "cpu"  # the start noise must not depend on the GPU type

        def execute(run):
            self._gv_denoiser.run = run
            try:
                return super(VideoWorkerExtension, self).execute_model(req, *args, **kwargs)
            finally:
                self._gv_denoiser.run = None

        return self._gv_check(order, execute) if order["mode"] == "check" else self._gv_record(req, order, execute)

    def _gv_prepare(self):
        """The hooks on the pipeline, one time, when it is loaded."""
        if getattr(self, "_gv_denoiser", None) is None:
            from vllm_omni.diffusion.attention.layer import Attention

            # The attention code of a B200 can become a part of the compiled block, and the block then rounds in another
            # way. Out of the block for all GPU types, thus all nodes round in the same way.
            Attention._forward_impl = torch.compiler.disable(Attention._forward_impl)
            self._gv_denoiser = Denoiser(self.model_runner.pipeline)
            self._gv_stop_decoders(self.model_runner.pipeline)

    def _gv_record(self, req, order, execute):
        item, steps = order["id"], req.sampling_params.num_inference_steps

        def before_call(step):
            store.write(item, "progress", f"{step} {steps}".encode())
            self.gv_poc_work()

        record = Record(order["request"], before_call)
        out = execute(record)
        save(item, order["request"], record.rounds())
        return out

    def _gv_stop_decoders(self, pipeline):
        """A check does not need the video. The decoder of the pipeline ends it."""

        def wrap(owner):
            real = owner.decode

            def decode(*args, **kwargs):
                if isinstance(self._gv_denoiser.run, Replay):
                    raise Finished
                return real(*args, **kwargs)

            owner.__dict__["decode"] = decode

        for owner in (pipeline, *pipeline.children()):
            if callable(getattr(owner, "decode", None)):
                wrap(owner)

    def _gv_check(self, order, execute):
        from vllm_omni.errors import OmniClientError

        item, result = order["id"], dict(reason="", chain=None, noise=None)
        randomness = bytes.fromhex(order["randomness"])
        replay = Replay(Opening(store.read(item, "opening.bin"), order["root"], order["request"], randomness))
        try:
            with contextlib.suppress(Finished):
                execute(replay)
            store.write(item, "answer.bin", replay.result())
            result["chain"], result["noise"] = replay.chain, replay.noise
        except Refused as e:
            result["reason"] = str(e)
        store.write(item, "check.json", json.dumps(result).encode())
        raise OmniClientError("the check is complete")  # there is no video to return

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

    def gv_poc_work(self) -> dict:
        """Does the PoC work that waits. A generation calls this before each call of the model."""
        if poc_queue.names(".task") or poc_queue.names(poc_queue.ORDER):
            self._gv_prepare()
            run, self._gv_denoiser.run = self._gv_denoiser.run, None
            try:
                with self._gv_poc() as model:
                    poc_queue.work(model)
            finally:
                self._gv_denoiser.run = run
        return {}
