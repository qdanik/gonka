"""PoC only: one transformer call on synthetic inputs for each model family.

A PoC model has poc_times, poc_latent, poc_text and forward(x, t, text, keys).
"""

import torch

from .poc import BLOCKS, noise


def poc_model(pipeline):
    for name, model in (("MiniMaxH3", H3Poc), ("Wan", WanPoc)):
        if type(pipeline).__name__.startswith(name):
            return model(pipeline)
    raise ValueError(f"no PoC for {type(pipeline).__name__}")


class Reflections:
    """Householder reflections of each block output, one vector for each nonce, block and call. With them each nonce
    runs its own function of the model."""

    def __init__(self, transformers: list, block_class: str):
        self.keys = None  # of the nonces in the next call. None: no reflections
        blocks = [m for t in transformers for m in t.modules() if type(m).__name__ == block_class]
        for i, block in enumerate(blocks):
            block.register_forward_hook(self._hook(i))

    def _hook(self, i):
        def hook(module, args, out):
            if self.keys is None:
                return None
            h, v = out.float(), noise(self.keys, BLOCKS + i, (1, out.shape[-1])).float()
            if h.dim() == 2:  # packed tokens of one nonce
                v = v[0]
            v = v / v.norm(dim=-1, keepdim=True)
            return (h - 2.0 * (h * v).sum(-1, keepdim=True) * v).to(out.dtype)

        return hook


class WanPoc:
    """Wan 2.1, Wan 2.2 T2V-A14B and Wan 2.2 TI2V-5B. The two calls use the two expert transformers of Wan 2.2."""

    poc_times, poc_text = (1000.0, 500.0), (16, 4096)

    def __init__(self, pipeline):
        self.p, self.device = pipeline, pipeline.device
        self.experts = [pipeline.transformer]  # high noise, or the only model
        if getattr(pipeline, "transformer_2", None) is not None:
            self.experts.append(pipeline.transformer_2)  # low noise
        self.poc_latent = (pipeline.vae.config.z_dim, 1, 8, 8)  # 16 tokens
        self.reflections = Reflections(self.experts, "WanTransformerBlock")

    def forward(self, x, t, text, keys):
        model = self.experts[-1 if t < 800 else 0]
        dtype = next(model.parameters()).dtype
        self.reflections.keys = keys
        try:
            return self.p.predict_noise(
                current_model=model,
                hidden_states=x.to(dtype),
                timestep=torch.full((len(x),), t, device=self.device),
                encoder_hidden_states=text.to(dtype),
                attention_kwargs={},
                return_dict=False,
            ).float()
        finally:
            self.reflections.keys = None


class H3Poc:
    """MiniMax H3 on a small layout, 4 seconds at 128x128. The text rows are synthetic, so that a node gets the same
    function with or without its text encoder. The latent of the chain is the video rows; the audio rows are zero."""

    poc_times, poc_text = (1000.0, 500.0), (1, 1)

    def __init__(self, pipeline):
        from vllm_omni.diffusion.models.minimax_h3 import pipeline_minimax_h3 as h3
        from vllm_omni.diffusion.worker.utils import StepRequestState
        from vllm_omni.inputs.data import OmniDiffusionSamplingParams

        self.device, name = pipeline.device, "gonka-video/poc"
        size = dict(height=128, width=128, num_frames=97, fps=24.0, extra_args=dict(aspect_ratio="1:1"))
        sampling = OmniDiffusionSamplingParams(num_inference_steps=4, seed=0, **size)
        hidden = noise(torch.zeros(1, dtype=torch.int64), 0, (32, 5120))[0].bfloat16() / 64
        text = dict(hidden_states=hidden, token_tags=torch.zeros(len(hidden), dtype=torch.int64))
        prompt = dict(prompt=name, additional_information=dict(text_encoder_output=text))
        with torch.inference_mode():
            state = pipeline.prepare_encode(StepRequestState(request_id=name, sampling=sampling, prompt=prompt))
        self.branch, self.transformer = state.extra[h3._STEP_BRANCH], state.extra[h3._STEP_TRANSFORMER]
        self.audio = torch.zeros(tuple(state.extra[h3._STEP_AUDIO_ROWS].shape), device=self.device)
        self.poc_latent = tuple(state.latents.shape[::-1])  # width, rows
        self.reflections = Reflections([self.transformer], "MiniMaxH3DiTBlock")

    def forward(self, x, t, text, keys):
        """The transformer takes one sequence, so this is one call for each row of x [B, width, rows]."""
        out, time = [], 1.0 - t / 1000.0
        try:
            for row, key in zip(x, keys.split(1)):
                self.reflections.keys = key
                video, _ = self.transformer(
                    **self.branch.forward_kwargs(
                        video_rows=row.T.contiguous(),
                        audio_rows=self.audio,
                        t_video=time,
                        t_audio=time,
                        imgvid_cond_timestep=max(time, 0.999),
                        audio_ref_cond_timestep=1.0,
                    )
                )
                out.append(video.float().T)
        finally:
            self.reflections.keys = None
        return torch.stack(out)
