"""videoval's model interface over a vLLM-Omni Wan pipeline: its text encoder, transformers
(with whatever compilation, attention backend and parallelism the server was started with) and VAE.

It serves Wan 2.1 (one transformer), Wan 2.2 T2V-A14B (two expert transformers, one for high noise
and one for low noise) and Wan 2.2 TI2V-5B in its text-to-video mode (another VAE)."""
import torch

BOUNDARY = 0.875            # Wan 2.2 text-to-video default; the engine value has priority


class OmniWan:
    block_class = "WanTransformerBlock"

    def __init__(self, pipeline):
        self.p = pipeline
        self.device = pipeline.device
        self.high = pipeline.transformer                         # high noise, or the only model
        self.low = getattr(pipeline, "transformer_2", None)      # low noise (Wan 2.2 A14B)
        self.experts = [m for m in (self.high, self.low) if m is not None]
        if not self.experts:
            raise ValueError("the pipeline has no transformer")
        self.two_stage = self.high is not None and self.low is not None
        ratio = getattr(pipeline, "boundary_ratio", None)
        self.boundary = float(ratio) if ratio is not None else BOUNDARY
        config = self.experts[0].config
        z = pipeline.vae.config.z_dim
        self.poc_latent = (z, 12, 32, 32)
        self.poc_context = (512, int(getattr(config, "text_dim", 4096)))
        layers = int(getattr(config, "num_layers", 0))
        self.name = ("wan2.2-t2v-a14b" if self.two_stage else "wan2.2-ti2v-5b" if z == 48
                     else "wan2.1-t2v-14b" if layers >= 40 else "wan2.1-t2v-1.3b")
        self._embeds = {}
        self._reflections = None

    def reflect(self, seeds, step=0):
        """Per-nonce reflections of the block outputs for the next forward calls (PoC)."""
        if self._reflections is None:
            from videoval.reflect import Reflections
            self._reflections = Reflections(self.experts, self.block_class)
        self._reflections.set(seeds, step)

    def _expert(self, timestep: float, boundary: float = None):
        """The transformer the engine uses at this timestep (0..1000)."""
        if not self.two_stage:
            return self.experts[0]
        return self.low if timestep < 1000.0 * (self.boundary if boundary is None else boundary) else self.high

    def latent_shape(self, req):
        t, s = self.p.vae_scale_factor_temporal, self.p.vae_scale_factor_spatial
        return (self.p.vae.config.z_dim, (req.frames - 1) // t + 1, req.height // s, req.width // s)

    @torch.inference_mode()
    def embed(self, prompt: str, negative: str):
        key = (prompt, negative)
        if key not in self._embeds:
            self._embeds[key] = self.p.encode_prompt(
                prompt=prompt, negative_prompt=negative, do_classifier_free_guidance=True,
                num_videos_per_prompt=1, max_sequence_length=512, device=self.device)
        return self._embeds[key]

    def _call(self, model, x, t, c):
        dtype = next(model.parameters()).dtype
        return dict(hidden_states=x.to(dtype), timestep=t, encoder_hidden_states=c.to(dtype),
                    attention_kwargs={}, return_dict=False, current_model=model)

    @torch.inference_mode()
    def forward(self, x, t, c):
        """One transformer call without guidance; all rows have the same timestep (PoC)."""
        return self.p.predict_noise(**self._call(self._expert(float(t[0])), x, t, c)).float()

    @torch.inference_mode()
    def velocity(self, x, sigma, pos, neg, guidance, pair=False):
        """Guided velocity. An item of `guidance` is a scale, or (scale for high noise, scale for
        low noise, boundary) for the two expert models; all rows of a batch must have the same.

        The engine calculates the two guidance rows in two calls. With `pair` they are one batch;
        this is a second honest layout, used to measure the honest difference on one GPU."""
        items = {_scales(g) for g in (guidance if isinstance(guidance, list) else [guidance])}
        if len(items) != 1:
            raise ValueError("requests of one batch must share the guidance scales and the boundary")
        g_high, g_low, boundary = items.pop()
        timestep = float(sigma) * 1000
        model = self._expert(timestep, boundary)
        scale = float(g_low if (self.two_stage and model is self.low and g_low is not None) else g_high)
        t = torch.full((x.shape[0],), timestep, device=x.device)
        cfg = scale > 1.0
        if pair and cfg:
            b = x.shape[0]
            out = self.p.predict_noise(**self._call(model, torch.cat([x, x]), torch.cat([t, t]),
                                                    torch.cat([pos, neg]))).float()
            return out[b:] + scale * (out[:b] - out[b:])
        return self.p.predict_noise_maybe_with_cfg(
            do_true_cfg=cfg, true_cfg_scale=scale, positive_kwargs=self._call(model, x, t, pos),
            negative_kwargs=self._call(model, x, t, neg) if cfg else None, cfg_normalize=False).float()

    @torch.inference_mode()
    def decode(self, x):
        video = self.p._decode_latents(x, output_type="np")
        frames = ((video.float().clamp(-1, 1) + 1) * 127.5).round().to(torch.uint8)
        return frames[0].permute(1, 2, 3, 0).cpu().numpy()


def _scales(g):
    """(scale for high noise, scale for low noise or None, boundary or None) of one request."""
    if not isinstance(g, (list, tuple)):
        return float(g), None, None
    return float(g[0]), None if g[1] is None else float(g[1]), None if g[2] is None else float(g[2])
