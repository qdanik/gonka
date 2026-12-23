# gonka-video

A plugin for vLLM-Omni 0.34. It adds inference with a commitment, validation of one denoise step by another host, and
PoC on the same model. MLNode starts it as its model process: `python -m gonka_video.serve`. The image and the commands
are in [docs/video-node.md](../../docs/video-node.md).

## Validation

1. The host makes the video with the usual code of the engine. The plugin copies the latents of each step and calculates
   a fingerprint of each model output: 4096 signed sums.
2. The host publishes the commitment: one SHA-256 value over all latents, all fingerprints, the request and the MP4.
3. Random data that did not exist before the commitment selects one step.
4. The host sends the latents of this step and the fingerprints of three steps before and after it. It deletes the
   latents of all other steps.
5. The validator runs the same request. Its model runs only in the selected step, from the latents of the host.
6. The validator publishes the hash of its fingerprints. Then the host opens its own fingerprint of this step.

A check refuses when one number is outside its limit. The caller sends `limits` with the check, because each model needs
its own values:

| Number | Question | Default | Wan 2.2 T2V-A14B | MiniMax H3 |
| --- | --- | --- | --- | --- |
| `difference`, at most | Is it the same model? | 0.10 | 0.05 | 0.10 |
| `novelty`, at least | Did the host calculate this step? | 0.15 | 0.35 | 0.5 |
| `part`, at least | Did it calculate the full frame? | 0.05 | 0.15 | 0.25 |
| `chain`, at most | Do the latents follow from the request? | 0.10 | 0.10 | 0.10 |

**Novelty.** The path from noise to video is smooth, so a host that skips a step can mix the answers of other steps. The
validator removes from both answers all that the near fingerprints predict and compares what stays:

```
rest(x) = x - (best linear mix of the near fingerprints for x)
novelty = cosine of rest(host) and rest(validator)
```

Both rests come from the model when the host calculated the step: the cosine is near 1. The rest of a mixture has no
relation to the model: the cosine is near 0. `part` is the smallest novelty of eight parts of the output.

**Chain.** In all other steps the validator gives tags to the engine in place of model outputs. The latents that arrive
at the selected step show the factor of each output. With these factors the fingerprints of the host must give the
fingerprint of its latents. This finds another seed, another schedule or another number of steps.

## Limits of the method

- The validator does not check the near fingerprints. A host that adds noise to them gets a higher novelty for a skipped
  step. With the limits for the two models a check still finds it in 35 to 60% of the cases on Wan and in 52 to 94% on
  H3. With the default limits it finds it in 14% or less.
- One check sees one step. Judge a host by many videos.
- int8 weights and most checks of FP8 weights pass.
- The check finds each skipped step, also when the video stays good. Step caches must be off.
- The check does not compare the MP4 with the record.
- The sampler must be linear, with one factor for all values: no guidance rescale and no noise in the steps.
- Requests with images, video or audio as input are refused.

## Tests

```bash
python -m pytest tests     # on the CPU
```
