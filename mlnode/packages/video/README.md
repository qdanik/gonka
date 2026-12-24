# gonka-video

A plugin for vLLM-Omni 0.34. It adds inference with a commitment, validation of one denoise step by another host, and
PoC on the same model. MLNode starts it as its model process: `python -m gonka_video.serve`. The image and the commands
are in [docs/video-node.md](../../docs/video-node.md).

## Validation

1. The host makes the video with the usual code of the engine. The plugin copies the latents of each step and calculates
   a fingerprint of each model output: 4096 signed sums.
2. The host publishes the commitment: one SHA-256 value over all latents, all fingerprints, the text embeddings, the
   request and the MP4.
3. Random data that did not exist before the commitment selects one step.
4. The host sends the latents of this step, its text embeddings, and the fingerprints of three steps before and after
   it. It deletes the latents of all other steps.
5. The validator runs the same request. Its model runs only in the selected step, from the latents and the text
   embeddings of the host. Then it runs this step again with other last bits in some of the latents. The change of its
   own answer is the rounding noise of this step.
6. The validator publishes the hash of its fingerprints. Then the host opens its own fingerprint of this step.

A check refuses when one number is outside its limit. The defaults are for MiniMax H3. For Wan the caller sends its two
smaller `limits` with the check:

| Number | Question | MiniMax H3, default | Wan 2.2 T2V-A14B |
| --- | --- | --- | --- |
| `difference`, at most | Is it the same model? | 0.10 | 0.05 |
| `rounding`, at most | Is the difference only rounding noise? | 1.5 | 1.2 |
| `novelty`, at least | Did the host calculate this step? | 0.7 | 0.7 |
| `part`, at least | Did it calculate the full frame? | 0.6 | 0.6 |
| `chain`, at most | Do the latents follow from the request? | 0.02 | 0.02 |

**Rounding.** Two GPU types round in different ways, and the difference of two honest answers depends on the model, the
prompt and the step. The own noise of the validator depends on them in the same way, so the ratio does not:

```
rounding = |host - validator| / |validator - validator with other last bits|
```

RTX 3090, H100 and B200 nodes checked each other:

| Host | Wan 2.2 T2V-A14B | MiniMax H3 |
| --- | --- | --- |
| Honest | 0.85 to 1.13 | 0.64 to 1.30 |
| Skipped step, the smallest value | 3.3 | 1.9 |
| int8 weights, the smallest value | 1.25 | 1.21 |
| int8 weights, refused checks | 161 of 161 | 38 of 41 |

Three rules keep an honest host near 1:

- The attention code runs out of the compiled blocks, so all GPU types run the same graph.
- The validator uses the text embeddings of the host. The text encoders of two GPU types differ by 2%. The check refuses
  text embeddings that differ by more than 10% from those of the validator.
- All nodes use the same image, and the compiler is on.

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

- One check sees one step. A host that skips few steps passes a part of the checks, so judge a host by many videos.
- The check finds each skipped step, also when the video stays good. Step caches must be off.
- The weights in the tests were rounded, and the arithmetic was BF16. Real FP8 and int8 kernels were not measured.
- The check does not compare the MP4 with the record.
- The sampler must be linear, with one factor for all values: no guidance rescale and no noise in the steps.
- Requests with images, video or audio as input are refused.

## Tests

```bash
python -m pytest tests     # on the CPU
```
