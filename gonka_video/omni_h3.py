"""videoval's model interface over the vLLM-Omni MiniMax H3 pipeline.

MiniMax H3 makes video and audio together and the engine owns its sampler: the two streams have
their own noise schedules. Thus this adapter does not calculate a velocity. It drives the step
interface of the engine (prepare_encode, denoise_step, post_decode) and gives videoval a model that
owns its sampler (see flow.is_stepper).

The committed latent of a step is one flat array: the video rows [rows, 96], then the audio rows
[rows, 32]. MiniMax H3 checkpoints are CFG-distilled; the guidance fields of a request have no
effect. Requests with image, video or audio conditions are not supported."""
import collections
import hashlib
import os

import numpy as np
import torch

CACHE = 4            # prepared requests kept in memory
TEXT_TOKENS, TEXT_WIDTH = 32, 5120


RATIOS = {"21:9": 21 / 9, "16:9": 16 / 9, "4:3": 4 / 3, "1:1": 1.0, "3:4": 3 / 4, "9:16": 9 / 16}


def aspect_ratio(width: int, height: int) -> str:
    """The aspect ratio name that MiniMax H3 requires in a text-to-video request, nearest to the size."""
    return min(RATIOS, key=lambda name: abs(RATIOS[name] - width / height))


def synthetic_text(prompt: str) -> dict:
    """Stand-in for the output of the text encoder, made from the prompt text only. It lets a node
    without the text encoder (67 GB) run the transformer for tests of the commitment, the checks
    and the PoC. The video has no relation to the prompt."""
    raw = hashlib.shake_256(b"gonka-video/h3-text/" + prompt.encode()).digest(TEXT_TOKENS * TEXT_WIDTH)
    hidden = torch.from_numpy(np.frombuffer(raw, np.int8).copy()).reshape(TEXT_TOKENS, TEXT_WIDTH).float() / 64
    return dict(hidden_states=hidden.to(torch.bfloat16).contiguous(), token_tags=torch.zeros(TEXT_TOKENS, dtype=torch.int64))


class OmniH3:
    name = "minimax-h3"

    def __init__(self, pipeline):
        self.p = pipeline
        self.device = pipeline.device
        self._ctx = collections.OrderedDict()

    # ------------------------------------------------------------------ request state
    def begin(self, req):
        """Encode the prompt and build the step state of the engine for this request (cached)."""
        return self._begin(req, synthetic=not getattr(self.p, "load_text_encoder", True))

    def _begin(self, req, synthetic: bool, test_mode_only: bool = True):
        from vllm_omni.diffusion.models.minimax_h3 import pipeline_minimax_h3 as h3
        from vllm_omni.diffusion.worker.utils import StepRequestState
        from vllm_omni.inputs.data import OmniDiffusionSamplingParams
        key = (req.request_id, req.prompt, req.seed, req.steps, req.frames, req.height, req.width)
        ctx = self._ctx.get(key)
        if ctx is not None:
            self._ctx.move_to_end(key)
            return ctx
        sampling = OmniDiffusionSamplingParams(height=req.height, width=req.width, num_frames=req.frames,
                                               num_inference_steps=req.steps, seed=req.seed, fps=float(req.fps),
                                               extra_args=dict(aspect_ratio=aspect_ratio(req.width, req.height)))
        prompt = req.prompt
        if synthetic:
            if test_mode_only and os.environ.get("GONKA_VIDEO_H3_SYNTHETIC_TEXT") != "1":
                raise ValueError("this node did not load the text encoder of MiniMax H3")
            prompt = dict(prompt=req.prompt, additional_information=dict(text_encoder_output=synthetic_text(req.prompt)))
        with torch.inference_mode():
            state = self.p.prepare_encode(StepRequestState(request_id=req.request_id, sampling=sampling, prompt=prompt))
        branch, sample = state.extra[h3._STEP_BRANCH], state.extra[h3._STEP_SAMPLING_STATE]
        steps = len(sample.sigmas[0]) - 1
        if steps != req.steps:
            raise ValueError(f"MiniMax H3 runs {steps} steps for this request; the request has steps={req.steps}")
        if not (bool(branch.update_mask.all()) and bool(branch.audio_update_mask.all())):
            raise ValueError("requests with condition rows are not supported")
        ctx = dict(state=state, keys=h3, fps=req.fps, steps=steps, sigmas=sample.sigmas[0],
                   video=tuple(state.latents.shape), audio=tuple(state.extra[h3._STEP_AUDIO_ROWS].shape))
        self._ctx[key] = ctx
        while len(self._ctx) > CACHE:
            self._ctx.popitem(last=False)
        return ctx

    def latent_shape(self, req):
        ctx = self.begin(req)
        return (int(np.prod(ctx["video"])) + int(np.prod(ctx["audio"])),)

    def sigma(self, ctx, k):
        """Noise level of the video stream before step k."""
        return float(ctx["sigmas"][k])

    def _split(self, ctx, x):
        n = int(np.prod(ctx["video"]))
        return x[:n].reshape(ctx["video"]), x[n:].reshape(ctx["audio"])

    def parts(self, ctx, x):
        """The two streams as [channels, rows] tensors for the comparison."""
        video, audio = self._split(ctx, x)
        return [video.T, audio.T]

    def _load(self, ctx, k, x):
        """Put the latent before step k into the step state of the engine."""
        state, h3 = ctx["state"], ctx["keys"]
        video, audio = self._split(ctx, x.to(self.device).float())
        state.latents = video.clone()
        state.extra[h3._STEP_AUDIO_ROWS] = audio.clone()
        state.step_index = k
        sample = state.extra[h3._STEP_SAMPLING_STATE]
        sample.step_index = k
        sample.history = None
        return state

    def _flat(self, ctx):
        state, h3 = ctx["state"], ctx["keys"]
        return torch.cat([state.latents.reshape(-1), state.extra[h3._STEP_AUDIO_ROWS].reshape(-1)]).float()

    # ------------------------------------------------------------------ sampler and decode
    @torch.inference_mode()
    def advance(self, ctx, k, x):
        """One sampler step of the engine from the latent x before step k."""
        state = self._load(ctx, k, x)
        error = self.p.denoise_step(None, states=[state]).get(state.request_id)
        if error is not None:
            raise error
        return self._flat(ctx)

    @torch.inference_mode()
    def frames(self, ctx, x):
        """Final latent -> uint8 frames [F, H, W, 3]."""
        state = self._load(ctx, ctx["steps"], x)
        video = self.p.post_decode(state).output[0]          # the engine returns uint8 [1, F, H, W, 3]
        if video.dtype != torch.uint8 or video.dim() != 5 or video.shape[-1] != 3:
            raise ValueError(f"unexpected video output of MiniMax H3: {video.dtype} {tuple(video.shape)}")
        return video[0].cpu().numpy()

    @torch.inference_mode()
    def video(self, ctx, x, quality: float):
        """The MP4 file of the request, with its audio stream. The engine encodes it; `quality` has
        no effect."""
        state = self._load(ctx, ctx["steps"], x)
        shape = state.extra[ctx["keys"]._STEP_SHAPE]
        shape["preencode_mp4"] = True
        try:
            out = self.p.post_decode(state).output
        finally:
            shape["preencode_mp4"] = False
        data = out.video if hasattr(out, "video") else out[0]
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise ValueError(f"unexpected encoded output of MiniMax H3: {type(data).__name__}")
        return bytes(data)

    # ------------------------------------------------------------------ PoC
    # A PoC call is one transformer call on a fixed small layout (4 seconds at 128x128). The text
    # rows are always the stand-in ones, so that every node gets the same function with or without
    # its text encoder. The latent of the chain is the video rows; the audio rows are zero.
    POC_SIZE = dict(steps=4, frames=97, height=128, width=128, fps=24)
    block_class = "MiniMaxH3DiTBlock"
    poc_context = (1, 1)

    def _poc(self):
        ctx = getattr(self, "_poc_ctx", None)
        if ctx is None:
            from videoval.flow import Request
            ctx = self._begin(Request("gonka-video/poc", "gonka-video/poc", **self.POC_SIZE), synthetic=True, test_mode_only=False)
            self._ctx.pop(next(k for k, v in self._ctx.items() if v is ctx))       # keep it out of the request cache
            self._poc_ctx, self._poc_seeds, self._poc_step, self._reflections = ctx, None, 0, None
        return ctx

    @property
    def poc_latent(self):
        rows, width = self._poc()["video"]
        return (width, rows)

    def reflect(self, seeds, step=0):
        """Per-nonce reflections of the block outputs for the next forward calls (PoC)."""
        self._poc()
        self._poc_seeds, self._poc_step = seeds, step

    @torch.inference_mode()
    def forward(self, x, t, c):
        """One transformer call for each row of x [B, 96, rows]; t is 1000 times the noise level."""
        ctx = self._poc()
        h3, state = ctx["keys"], ctx["state"]
        branch, transformer = state.extra[h3._STEP_BRANCH], state.extra[h3._STEP_TRANSFORMER]
        if self._poc_seeds is not None and self._reflections is None:
            from videoval.reflect import Reflections
            self._reflections = Reflections(transformer, self.block_class)
        audio = torch.zeros(ctx["audio"], device=self.device)
        out = []
        try:
            for b in range(x.shape[0]):
                if self._poc_seeds is not None:
                    self._reflections.set([self._poc_seeds[b]], self._poc_step)
                time = 1.0 - float(t[b]) / 1000.0
                kwargs = branch.forward_kwargs(video_rows=x[b].T.contiguous().float(), audio_rows=audio, t_video=time, t_audio=time,
                                               imgvid_cond_timestep=max(time, 0.999), audio_ref_cond_timestep=1.0)
                video, _ = transformer(**kwargs)
                out.append(video.float().T)
        finally:
            if self._reflections is not None:
                self._reflections.set(None, 0)
        return torch.stack(out)
