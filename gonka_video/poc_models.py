"""PoC only: one transformer call on synthetic inputs for each model family. Inference and its
validation do not use this file (see worker.py).

A PoC model has poc_latent, poc_context, reflect(seeds, step) and forward(x, t, c)."""
import hashlib

import numpy as np
import torch

from videoval.reflect import Reflections


def poc_model(pipeline):
    name = type(pipeline).__name__
    if name.startswith("MiniMaxH3"):
        return H3Poc(pipeline)
    if name.startswith("Wan"):
        return WanPoc(pipeline)
    raise ValueError(f"no PoC for {name}")


class WanPoc:
    """Wan 2.1, Wan 2.2 T2V-A14B (two expert transformers) and Wan 2.2 TI2V-5B."""
    block_class = "WanTransformerBlock"

    def __init__(self, pipeline):
        self.p, self.device = pipeline, pipeline.device
        self.high = pipeline.transformer                         # high noise, or the only model
        self.low = getattr(pipeline, "transformer_2", None)      # low noise (Wan 2.2 A14B)
        self.experts = [m for m in (self.high, self.low) if m is not None]
        ratio = getattr(pipeline, "boundary_ratio", None)
        self.boundary = float(ratio) if ratio is not None else 0.875
        self.poc_latent = (pipeline.vae.config.z_dim, 12, 32, 32)
        self.poc_context = (512, int(getattr(self.experts[0].config, "text_dim", 4096)))
        self._reflections = None

    def reflect(self, seeds, step=0):
        """Per-nonce reflections of the block outputs for the next forward calls."""
        if self._reflections is None:
            self._reflections = Reflections(self.experts, self.block_class)
        self._reflections.set(seeds, step)

    @torch.inference_mode()
    def forward(self, x, t, c):
        """One transformer call; all rows have the same timestep."""
        model = self.experts[0]
        if len(self.experts) == 2:
            model = self.low if float(t[0]) < 1000.0 * self.boundary else self.high
        dtype = next(model.parameters()).dtype
        return self.p.predict_noise(current_model=model, hidden_states=x.to(dtype), timestep=t,
                                    encoder_hidden_states=c.to(dtype), attention_kwargs={}, return_dict=False).float()


class H3Poc:
    """MiniMax H3 on a fixed small layout (4 seconds at 128x128). The text rows are made from a fixed
    text, so that every node gets the same function with or without its text encoder. The latent of
    the chain is the video rows; the audio rows are zero."""
    block_class = "MiniMaxH3DiTBlock"
    poc_context = (1, 1)
    TEXT_TOKENS, TEXT_WIDTH = 32, 5120

    def __init__(self, pipeline):
        from vllm_omni.diffusion.models.minimax_h3 import pipeline_minimax_h3 as h3
        from vllm_omni.diffusion.worker.utils import StepRequestState
        from vllm_omni.inputs.data import OmniDiffusionSamplingParams
        self.device = pipeline.device
        sampling = OmniDiffusionSamplingParams(height=128, width=128, num_frames=97, num_inference_steps=4, seed=0,
                                               fps=24.0, extra_args=dict(aspect_ratio="1:1"))
        prompt = dict(prompt="gonka-video/poc", additional_information=dict(text_encoder_output=self._text()))
        with torch.inference_mode():
            state = pipeline.prepare_encode(StepRequestState(request_id="gonka-video/poc", sampling=sampling, prompt=prompt))
        self.branch, self.transformer = state.extra[h3._STEP_BRANCH], state.extra[h3._STEP_TRANSFORMER]
        self.audio = torch.zeros(tuple(state.extra[h3._STEP_AUDIO_ROWS].shape), device=self.device)
        rows, width = state.latents.shape
        self.poc_latent = (width, rows)
        self._seeds, self._step, self._reflections = None, 0, None

    def _text(self):
        raw = hashlib.shake_256(b"gonka-video/h3-text/gonka-video/poc").digest(self.TEXT_TOKENS * self.TEXT_WIDTH)
        hidden = torch.from_numpy(np.frombuffer(raw, np.int8).copy()).reshape(self.TEXT_TOKENS, self.TEXT_WIDTH).float() / 64
        return dict(hidden_states=hidden.to(torch.bfloat16).contiguous(),
                    token_tags=torch.zeros(self.TEXT_TOKENS, dtype=torch.int64))

    def reflect(self, seeds, step=0):
        self._seeds, self._step = seeds, step

    @torch.inference_mode()
    def forward(self, x, t, c):
        """One transformer call for each row of x [B, 96, rows]; t is 1000 times the noise level."""
        if self._seeds is not None and self._reflections is None:
            self._reflections = Reflections(self.transformer, self.block_class)
        out = []
        try:
            for b in range(x.shape[0]):
                if self._seeds is not None:
                    self._reflections.set([self._seeds[b]], self._step)
                time = 1.0 - float(t[b]) / 1000.0
                video, _ = self.transformer(**self.branch.forward_kwargs(
                    video_rows=x[b].T.contiguous().float(), audio_rows=self.audio, t_video=time, t_audio=time,
                    imgvid_cond_timestep=max(time, 0.999), audio_ref_cond_timestep=1.0))
                out.append(video.float().T)
        finally:
            if self._reflections is not None:
                self._reflections.set(None, 0)
        return torch.stack(out)
