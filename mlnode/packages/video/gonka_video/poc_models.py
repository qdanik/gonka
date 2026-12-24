"""PoC only: one transformer call on synthetic inputs for each model family.

A PoC model has poc_times, poc_latent, poc_text and forward(x, t, text, keys). `poc_batch` nonces go into one call: each
node can have its own value. A nonce is wrong when more than `poc_threshold` of its bits differ.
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
            v = noise(self.keys, BLOCKS + i, (1, out.shape[-1])).float()
            v = v / v.norm(dim=-1, keepdim=True)
            h = out.float().reshape(len(v), -1, out.shape[-1])  # MiniMax H3 has the tokens of all nonces in one row
            return (h - 2.0 * (h * v).sum(-1, keepdim=True) * v).reshape(out.shape).to(out.dtype)

        return hook


class WanPoc:
    """Wan 2.1, Wan 2.2 T2V-A14B and Wan 2.2 TI2V-5B. The two calls use the two expert transformers of Wan 2.2."""

    poc_times, poc_text, poc_batch, poc_threshold = (1000.0, 500.0), (64, 4096), 64, 0.0145

    def __init__(self, pipeline):
        self.p, self.device = pipeline, pipeline.device
        self.experts = [pipeline.transformer]  # high noise, or the only model
        if getattr(pipeline, "transformer_2", None) is not None:
            self.experts.append(pipeline.transformer_2)  # low noise
        self.poc_latent = (pipeline.vae.config.z_dim, 1, 32, 32)  # 256 tokens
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
    """MiniMax H3 on a small layout: 16 rows of text, 2 of audio and 16 of video, one latent frame of 128x128. The text
    rows come from the nonce, thus a node gets the same function with or without its text encoder. Near the time 1000
    the output is not stable: 19% of the bits change with the batch size."""

    poc_times, poc_text, poc_batch, poc_threshold = (600.0, 500.0), (16, 5120), 256, 0.024
    poc_latent = (96, 16)  # width, rows

    def __init__(self, pipeline):
        from vllm_omni.diffusion.models.minimax_h3 import batched_packing, denoise_loop, packed_sequence

        self.device, self.transformer = pipeline.device, pipeline.transformer
        self.pack = batched_packing.minimax_h3_batched_forward_kwargs
        rows, width = self.poc_text
        layout = packed_sequence.minimax_h3_packed_sequence(
            text_len=rows, latent_t=1, latent_h=8, latent_w=8, audio_t=1, include_keyframe_cond=False, seq_len=rows + 18
        )
        self.branch = denoise_loop.MiniMaxH3DenoiseBranch(
            packed=layout,
            text_embeddings=torch.zeros(rows, width),
            token_tags=layout["token_tags"],
            device=self.device,
        )
        self.audio = torch.zeros(2, 32, device=self.device)
        self.reflections = Reflections([self.transformer], "MiniMaxH3DiTBlock")

    def forward(self, x, t, text, keys):
        """The rows of all nonces go into one sequence. The attention of the engine keeps them apart."""
        n, time = len(x), 1.0 - t / 1000.0
        kwargs = self.pack(
            branches=[self.branch] * n,
            video_rows=list(x.transpose(1, 2)),
            audio_rows=[self.audio] * n,
            t_video=[time] * n,
            t_audio=[time] * n,
            imgvid_cond_timesteps=[max(time, 0.999)] * n,
            audio_ref_cond_timesteps=[1.0] * n,
        )
        kwargs["prompt_embeds"] = text.flatten(0, 1)
        self.reflections.keys = keys
        try:
            video, _ = self.transformer(**kwargs)
        finally:
            self.reflections.keys = None
        return video.float().unflatten(0, (n, -1)).transpose(1, 2)
