"""PoC only: one transformer call on synthetic inputs for each model family.

A PoC model has poc_latent, poc_context, reflect(seeds, step) and forward(x, t, c).
"""

import torch

from .poc import shake


def poc_model(pipeline):
    for name, model in (("MiniMaxH3", H3Poc), ("Wan", WanPoc)):
        if type(pipeline).__name__.startswith(name):
            return model(pipeline)
    raise ValueError(f"no PoC for {type(pipeline).__name__}")


class Reflections:
    """Householder reflections of each block output, one vector for each nonce, block and call. With them each nonce
    runs its own function of the model."""

    def __init__(self, transformers: list, block_class: str):
        self.blocks = [m for t in transformers for m in t.modules() if type(m).__name__ == block_class]
        self.seeds, self.step, self.table = None, 0, None
        for i, block in enumerate(self.blocks):
            block.register_forward_hook(self._hook(i))

    def set(self, seeds, step: int = 0):
        """The next calls use vectors from these nonce seeds. None: no reflections."""
        self.seeds, self.step, self.table = seeds, step, None

    def _hook(self, i):
        def hook(module, args, out):
            if self.seeds is None:
                return None
            if self.table is None:
                shape = (len(self.blocks), out.shape[-1])
                table = torch.stack([shake(s, b"R", self.step, shape) for s in self.seeds], 1).float().to(out.device)
                self.table = table / table.norm(dim=-1, keepdim=True)
            h, v = out.float(), self.table[i].unsqueeze(1)  # [B, 1, width]
            if h.dim() == 2:  # packed tokens of one nonce
                v = v[0]
            return (h - 2.0 * (h * v).sum(-1, keepdim=True) * v).to(out.dtype)

        return hook


class WanPoc:
    """Wan 2.1, Wan 2.2 T2V-A14B (two expert transformers) and Wan 2.2 TI2V-5B."""

    def __init__(self, pipeline):
        self.p, self.device = pipeline, pipeline.device
        self.experts = [pipeline.transformer]  # high noise, or the only model
        if getattr(pipeline, "transformer_2", None) is not None:
            self.experts.append(pipeline.transformer_2)  # low noise
        ratio = getattr(pipeline, "boundary_ratio", None)
        self.boundary = 0.875 if ratio is None else float(ratio)
        self.poc_latent = (pipeline.vae.config.z_dim, 12, 32, 32)
        self.poc_context = (512, int(getattr(self.experts[0].config, "text_dim", 4096)))
        self.reflect = Reflections(self.experts, "WanTransformerBlock").set

    def forward(self, x, t, c):
        """One transformer call; all rows have the same timestep."""
        model = self.experts[-1 if float(t[0]) < 1000.0 * self.boundary else 0]
        dtype = next(model.parameters()).dtype
        return self.p.predict_noise(
            current_model=model,
            hidden_states=x.to(dtype),
            timestep=t,
            encoder_hidden_states=c.to(dtype),
            attention_kwargs={},
            return_dict=False,
        ).float()


class H3Poc:
    """MiniMax H3 on a small layout, 4 seconds at 128x128. The text rows are synthetic, so that a node gets the same
    function with or without its text encoder. The latent of the chain is the video rows; the audio rows are zero."""

    poc_context = (1, 1)
    TEXT = (32, 5120)

    def __init__(self, pipeline):
        from vllm_omni.diffusion.models.minimax_h3 import pipeline_minimax_h3 as h3
        from vllm_omni.diffusion.worker.utils import StepRequestState
        from vllm_omni.inputs.data import OmniDiffusionSamplingParams

        self.device, name = pipeline.device, "gonka-video/poc"
        size = dict(height=128, width=128, num_frames=97, fps=24.0, extra_args=dict(aspect_ratio="1:1"))
        sampling = OmniDiffusionSamplingParams(num_inference_steps=4, seed=0, **size)
        hidden = shake(b"gonka-video/h3-text/", b"", 0, self.TEXT).float() / 64
        text = dict(hidden_states=hidden.bfloat16(), token_tags=torch.zeros(len(hidden), dtype=torch.int64))
        prompt = dict(prompt=name, additional_information=dict(text_encoder_output=text))
        with torch.inference_mode():
            state = pipeline.prepare_encode(StepRequestState(request_id=name, sampling=sampling, prompt=prompt))
        self.branch, self.transformer = state.extra[h3._STEP_BRANCH], state.extra[h3._STEP_TRANSFORMER]
        self.audio = torch.zeros(tuple(state.extra[h3._STEP_AUDIO_ROWS].shape), device=self.device)
        self.poc_latent = tuple(state.latents.shape[::-1])  # width, rows
        self.reflections, self.seeds = Reflections([self.transformer], "MiniMaxH3DiTBlock"), None

    def reflect(self, seeds, step: int = 0):
        self.seeds, self.step = seeds, step
        self.reflections.set(None)

    def forward(self, x, t, c):
        """One transformer call for each row of x [B, width, rows]; t is 1000 times the noise level."""
        out = []
        for i, seed in enumerate(self.seeds):
            self.reflections.set([seed], self.step)
            time = 1.0 - float(t[i]) / 1000.0
            video, _ = self.transformer(
                **self.branch.forward_kwargs(
                    video_rows=x[i].T.contiguous().float(),
                    audio_rows=self.audio,
                    t_video=time,
                    t_audio=time,
                    imgvid_cond_timestep=max(time, 0.999),
                    audio_ref_cond_timestep=1.0,
                )
            )
            out.append(video.float().T)
        return torch.stack(out)
