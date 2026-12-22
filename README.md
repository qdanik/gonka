# Video node: inference, inference validation and PoC for video diffusion

A second model engine for MLNode. It serves a video diffusion model on vLLM-Omni 0.34 and adds what
the network needs on top of plain generation:

- **Inference with a commitment.** The executor hashes the latent before every denoising step, and
  the final one, into a Merkle tree and returns the root with the video.
- **Inference validation.** A validator picks a step from its secret, takes the two latents around
  that step with their proofs, runs the model once and compares. One check costs one model call out
  of `steps`. A second check ties the delivered MP4 to the final latent.
- **PoC.** A nonce is a chain of four transformer calls on inputs made from the nonce seed; every
  block output is reflected by a per-nonce vector; the artifact is the sign bits of each call.

MLNode itself is not changed. It starts the engine named by `MLNODE_VLLM_MODULE`, proxies `/v1/*` to
it and fans its PoC routes out to `/api/v1/pow/*`; this engine answers on the same paths and in the
same shapes as the LLM engine with the `gonka_poc` plugin.

## Models

| Model | Name in the plugin | Sampler | Thresholds file |
| --- | --- | --- | --- |
| Wan 2.2 T2V-A14B | `wan2.2-t2v-a14b` | Euler of the plugin; two transformers, one above and one below `boundary` | Yes, provisional |
| MiniMax H3, partition `FL2VA` | `minimax-h3` | The sampler of the engine, one step at a time | Yes, provisional |
| Wan 2.1 T2V 1.3B | `wan2.1-t2v-1.3b` | Euler of the plugin | Yes, from another engine |
| Wan 2.1 T2V 14B, Wan 2.2 TI2V-5B | `wan2.1-t2v-14b`, `wan2.2-ti2v-5b` | Euler of the plugin | No |

Wan 2.2 T2V-A14B has a high-noise and a low-noise transformer. A request gives `guidance` for the
high-noise one, `guidance_2` for the low-noise one and `boundary` (default of the model, 0.875).

MiniMax H3 makes video and audio together. The engine owns its sampler, because the two streams
have different noise schedules. The committed latent of a step is one flat array: the video rows,
then the audio rows. The checkpoints are CFG-distilled, thus `guidance` has no effect. A request
must have 4 to 15 seconds at 24 fps (`frames` from 97 to 361) and a size near one of the aspect
ratios 21:9, 16:9, 4:3, 1:1, 3:4, 9:16. The delivered MP4 has the audio track.

## Layout

| Path | Contents |
| --- | --- |
| `videoval/` | Engine-independent logic: commitment and latent store, noise and Euler step, comparison and thresholds, PoC chain, block reflections, record-only tape, a Diffusers adapter, `python -m videoval generate\|check` |
| `gonka_video/` | vLLM-Omni integration: adapters (`omni_wan.py`, `omni_h3.py`), worker extension (`gv_*` methods), HTTP routes, `python -m gonka_video.serve` |
| `thresholds/` | Step-check thresholds, one file for each model name |
| `tests/` | CPU tests with toy models |
| `scripts/` | `run-node.sh`, `test-node.py`, `calibrate.py`, `build-image.sh`, `run-mlnode.sh`, `test-mlnode.py` take paths from arguments and the environment. The other scripts are the harness of 2026-12-18 with fixed paths |
| `docker/Dockerfile` | Development image from the local source. The release image is built from `mlnode/packages/api/Dockerfile.video` of the gonka repository |
| `experiments/` | Measurement scripts of 2026-12-17 (H200, B200) and 2026-12-21 (tape, limits for each step) |

## How the check works

1. The noise of a request comes from SHAKE-256 and Box-Muller over the request id and seed, not from
   a torch generator, so every machine gets the same first latent.
2. Wan models: sampling is Euler on the flow-matching sigma grid. The velocity of step `k` is
   `(x[k+1] - x[k]) / (sigma[k+1] - sigma[k])`, so two adjacent latents are enough. The validator
   calculates its own velocity at `x[k]`.
3. MiniMax H3: the validator runs one step of the engine sampler from `x[k]` and compares its
   latent change with `x[k+1] - x[k]`, for the video rows and for the audio rows.
4. Link to the request noise. A latent before step `k` contains the request noise with a coefficient
   near `sigma[k]`. The check rejects a latent with a coefficient below `0.8 * sigma[k] + 0.01`, and
   a final latent below `0.01`. This stops a record of another request (a cached video).
5. The two results are cleaned of what needs no model (the part along the input latent, the
   per-channel mean) and reduced to 4096 sign bits of seeded sums. The statistic is the number of
   bits that differ. The limit depends on the position of the step: 50 positions, each with the
   largest honest value in the 2 positions around it, multiplied by a margin.
6. The MP4 is decoded and compared with the VAE decode of the final latent by PSNR.

`scripts/calibrate.py` makes a thresholds file on a running node. The node generates videos and
checks every step in two honest ways. One GPU gives provisional thresholds only; thresholds for a
network need the same checks between different GPU types.

## Routes added to the engine

| Route | Purpose |
| --- | --- |
| `POST /v1/videos/committed` | Generate; returns id, commitment, timings |
| `GET /v1/videos/committed/{id}` | Request and commitment |
| `GET /v1/videos/committed/{id}/content` | The MP4 |
| `GET /v1/videos/committed/{id}/latents/{k}` | One latent (float32) with its Merkle proof in headers |
| `POST /v1/videos/committed/{id}/calibration` | Honest differences for every step of this generation (input of `calibrate.py`) |
| `POST /v1/videos/validation/step` | Check one step of another node's generation; fetches the latents from `executor_url` |
| `POST /v1/videos/validation/end` | Check the delivered video against the final latent |
| `/api/v1/pow/init/generate`, `generate`, `generate/{id}`, `status`, `stop`, `versions` | PoC, MLNode backend protocol; callbacks to `{url}/generated` and `{url}/validated` |
| `GET /api/v1/pow/selftest` | One PoC nonce with and without reflections: number of reflected blocks, bits that differ |

The engine's own `/v1/videos` routes keep working and make no commitment.

## Build and run

The release image comes from `mlnode/packages/api/Dockerfile.video` of the gonka repository. It takes
this plugin from GitHub at a pinned commit.

```bash
GV=/root/gv bash scripts/build-image.sh /path/to/Dockerfile.video ghcr.io/gonka-ai/mlnode:4.1.0-cu12-video-rc2
docker run -d --gpus all --network host --shm-size 16g -v /models:/models:ro \
  -e GONKA_VIDEO_SECRET=<hex> ghcr.io/gonka-ai/mlnode:4.1.0-cu12-video-rc2 \
  python -m uvicorn api.app:app --host 0.0.0.0 --port 8080
```

Wan 2.2 T2V-A14B (Diffusers layout; 71 GiB of GPU memory in BF16):

```bash
curl -X POST localhost:8080/api/v1/inference/up -H 'Content-Type: application/json' -d '{
  "model": "/models/Wan2.2-T2V-A14B-Diffusers", "dtype": "auto", "additional_args": ["--max-num-seqs", "1"]}'
curl -X POST localhost:8080/v1/videos/committed -H 'Content-Type: application/json' -d '{
  "prompt": "A red fox running through deep snow", "frames": 33, "steps": 40,
  "guidance": 4.0, "guidance_2": 3.0, "shift": 12.0, "seed": 0}'
```

MiniMax H3. The engine reads the native partition `FL2VA/` of the model repository, not the
Diffusers folders at the top level. The weights of the full partition are 143 GB in BF16 (transformer 66 GB,
text encoder 67 GB, video VAE 10 GB); the GPU also needs working memory:

```bash
curl -X POST localhost:8080/api/v1/inference/up -H 'Content-Type: application/json' -d '{
  "model": "/models/MiniMax-H3", "dtype": "auto",
  "additional_args": ["--max-num-seqs", "1", "--task-type", "fl2va", "--trust-remote-code"]}'
curl -X POST localhost:8080/v1/videos/committed -H 'Content-Type: application/json' -d '{
  "prompt": "A red fox running through deep snow", "frames": 97, "height": 320, "width": 576,
  "fps": 24, "steps": 50, "seed": 0}'
```

Test mode for a GPU that cannot hold the text encoder. Add
`"--stage-overrides", "{\"0\": {\"model_loaded\": {\"text_encoder\": false}}}"` to `additional_args`
and start the container with `-e GONKA_VIDEO_H3_SYNTHETIC_TEXT=1`. The adapter then makes stand-in
text conditioning from the prompt text. The commitment, the checks and the PoC work; the video has
no relation to the prompt. Without the variable such a node refuses requests.

Wait for `inference_healthy: true` in `/api/v1/state` before the first request; until then the
MLNode proxy answers 503.

Environment of the engine: `GONKA_VIDEO_STORE` (latent store), `GONKA_VIDEO_THRESHOLDS` (a file, or
a folder with one file for each model name), `GONKA_VIDEO_SECRET` (validator secret, hex),
`GONKA_VIDEO_MIN_PSNR` (default 20). The image sets `MLNODE_VLLM_MODULE=gonka_video.serve`,
`VLLM_PYTHON_PATH` and `MLNODE_HANG_GRACE_SEC=0`.

Tests: `pip install -e . pytest && python -m pytest` in `video/`.

## Measured (A100 80 GB, vLLM-Omni 0.34, BF16, 2026-12-22)

| What | Wan 2.2 T2V-A14B | MiniMax H3 (stand-in text) |
| --- | --- | --- |
| Request | 33 frames 480x832, 40 steps, guidance 4.0 and 3.0, shift 12 | 97 frames 320x576 at 24 fps with audio, 12 steps |
| Generation with the commitment | 186 s (model 178 s, commitment 0.15 s) | 25 s (model 21 s) |
| Step check of the own generation | 0 bits differ of 4096 | 0 bits differ of 4096 |
| End check of the own video | 35 dB | 34 to 38 dB |
| Coefficient of the request noise in the final latent | 0.05 to 0.09 | 0.08 |
| Record under another seed | Rejected, coefficient 0.0002 | Rejected, coefficient below 0.002 |
| Another prompt | Rejected, 382 bits differ (limit about 100) | Not found, see Limits |
| Honest checks for the thresholds, one GPU | 120 checks, largest 107 bits, 6.6% | 150 checks, largest 87 bits, 6.0% |
| PoC mining with reflections | 32 nonces/min | 64 to 72 nonces/min |
| PoC replay, same node / another block hash | 0 of 32 mismatch / 32 of 32 | 0 of 32 mismatch / 32 of 32 |
| PoC self-test | - | 50 reflected blocks; 1606 of 4096 bits differ without reflections |

The image `4.1.0-cu12-video-rc2` (from `Dockerfile.video`, this plugin at commit `46a3c88`, torch
2.14 cu126) passed the same steps through the API of MLNode with the two models
(`scripts/run-mlnode.sh`):

| Step through MLNode on port 8080 | Wan 2.2 T2V-A14B | MiniMax H3 (stand-in text) |
| --- | --- | --- |
| `POST /api/v1/inference/up` | `OK` in 159 s | `OK` in 87 s |
| Generation with the commitment | 188 s, 40 steps | 81 s, 50 steps |
| Step checks, 7 steps and the secret step | Valid, 0 bits differ | Valid, 0 bits differ |
| End check | Valid, 35.7 dB | Valid |
| Wrong commitment / record under another seed | Rejected / rejected | Rejected / rejected |
| Another prompt | Rejected, 515 bits differ | Not found, see Limits |
| PoC `init/generate` | 32 nonces/min | 69 nonces/min |
| PoC `generate` with validation / another block hash / queued | 0 of 32 mismatch / 32 of 32 / callback arrived | 0 of 32 mismatch / 32 of 32 / callback arrived |
| GPU memory in use | 71 GiB | 74 GiB (from the run without Docker) |

Earlier numbers (Wan 2.1 1.3B on A100 and H200, 2026-12-18): 33 frames at 1.31 videos/min on
vLLM-Omni (Diffusers 1.07); the honest velocity difference between an H200 and an A100 is 5.2%
median and 11.9% max; a distilled model and made-up chains are found by one check in 96 to 100% of
cases; 8-bit weights are inside the honest difference. The scripts of the tests with Wan 2.1 14B
(limits for each step, tape; H200, 2026-12-21) are in `experiments/2026-12-21/`.

## Limits

- The thresholds for Wan 2.2 T2V-A14B and MiniMax H3 come from one GPU and 3 videos each. The honest
  level between GPU types is not measured for these models. Executor and validator must run the
  same image.
- MiniMax H3 was tested without its text encoder only. With stand-in text the prompt has almost no
  effect on the output (4 to 5% difference), thus the step check does not find another prompt in
  this mode. The path with the real text encoder needs a GPU that holds 143 GB of weights
  and is not tested.
- MiniMax H3 requests with image, video or audio conditions are not supported.
- On a driver that supports only CUDA 12 the PyPI vLLM 0.34 wheel (built for CUDA 13) works in
  compiled mode with `--diffusion-attention-backend TORCH_SDPA` only; `--enforce-eager` returns
  black frames there.
- `dist_threshold` for video PoC must be at least 0.04; the LLM default of 0.02 flags honest nodes.
- 8-bit weights are inside the honest difference and are not found.
- The record-only tape (`videoval/tape.py`) is not part of the node check.
- Not done: commitment on the engine's native `/v1/videos` path, multi-GPU modes, the chain and
  devshard side.
