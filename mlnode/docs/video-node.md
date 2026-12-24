# Video node

MLNode can serve a video model with the API that it has for language models: inference, validation and PoC. It starts the
engine that `MLNODE_VLLM_MODULE` names. The video image sets it to `gonka_video.serve`: vLLM-Omni with the plugin in
[packages/video](../packages/video). The chain and devshard do not call the video routes yet.

## Image

`ghcr.io/millcreek-rd/mlnode:4.1.0-video-rc7`. The package is private: use `docker login ghcr.io` first. To build it:

```bash
VERSION=4.1.0-video-rc7 make -C mlnode build-video
```

The engine uses CUDA 13 and needs an NVIDIA driver of version 580 or newer. A data center GPU can have an older driver:
the image then uses its compatibility libraries. This was tested on an A100 with driver 570.

## Models

```bash
hf download Wan-AI/Wan2.2-T2V-A14B-Diffusers --local-dir models/Wan2.2-T2V-A14B-Diffusers
hf download MiniMaxAI/MiniMax-H3 --include "FL2VA/*" --include "*.json" --include "*.py" \
  --include "*.txt" --local-dir models/MiniMax-H3
```

| Model | Download | GPU memory | Engine options (`additional_args`) |
| --- | --- | --- | --- |
| Wan 2.2 T2V-A14B | 126 GB | 80 GB | `--max-num-seqs 1` |
| MiniMax H3 | 145 GB | 180 GB | `--max-num-seqs 1 --task-type fl2va --trust-remote-code` |

A smaller GPU needs `--enable-layerwise-offload`. The weights then stay in RAM: 100 GB for Wan, 175 GB for H3. Both models
were tested on an RTX 3090 with this option.

A request for H3 must have 4 to 15 seconds at 24 fps and an aspect ratio of 21:9, 16:9, 4:3, 1:1, 3:4 or 9:16. The MP4 has
the audio track.

## Run

```bash
docker run -d --gpus all --network host --shm-size 16g -v $PWD/models:/models:ro \
  ghcr.io/millcreek-rd/mlnode:4.1.0-video-rc7 python -m uvicorn api.app:app --host 0.0.0.0 --port 8080

curl -X POST localhost:8080/api/v1/inference/up -H 'Content-Type: application/json' -d '{
  "model": "/models/Wan2.2-T2V-A14B-Diffusers", "dtype": "auto", "additional_args": ["--max-num-seqs", "1"]}'

curl localhost:8080/api/v1/state     # wait for "inference_healthy": true
```

For a node of the network use `deploy/join/docker-compose.mlnode-video.yml` together with `docker-compose.mlnode.yml`.

## Use

A request goes to the queue of the node and returns at once:

```bash
curl -X POST localhost:8080/v1/videos/committed -F prompt="A red fox runs through deep snow" -F size=832x480 \
  -F num_frames=81 -F num_inference_steps=40 -F guidance_scale=4.0 -F guidance_scale_2=3.0 -F flow_shift=12.0 -F seed=0

curl localhost:8080/v1/videos/committed/<id>                          # status, step, progress
curl -o video.mp4 localhost:8080/v1/videos/committed/<id>/content     # accepts Range
curl -X DELETE localhost:8080/v1/videos/committed/<id>                # stops the generation at its next step
```

| `status` | More fields |
| --- | --- |
| `queued` | |
| `in_progress` | `step`, `steps`, `progress` in percent |
| `completed` | `commitment` (`id`, `root`), `seconds` |
| `failed` | `error` |

`content` returns 409 until the status is `completed`. There is no part of the video before the end: the model calculates
all frames at the same time. All GPUs of a node share one queue, and a check goes before the generations that wait.

Another node checks this video. `request` and `commitment` come from the status of the completed video. `randomness` must come
from the chain after the commitment. Without it the validator makes a value, which is correct for tests only.

```bash
curl -X POST localhost:8080/v1/videos/validation -H 'Content-Type: application/json' -d '{
  "request": {...}, "commitment": {...}, "executor_url": "http://<executor>:8080", "randomness": "<hex>",
  "limits": {"difference": 0.05, "rounding": 1.2}}'
```

These `limits` are for Wan 2.2. MiniMax H3 uses the defaults. The answer has `valid`, `reasons`, the selected `round` and
the five numbers. The [README of the plugin](../packages/video/README.md) explains them. The status 502 means that the
executor did not answer. All nodes must use the same version of the image, with the compiler of the engine on.

## PoC

PoC uses the MLNode routes `/api/v1/inference/pow/init/generate`, `generate`, `status` and `stop`. One nonce is two calls
of the transformer on a small input: 256 tokens for Wan 2.2, with one call for each expert, and 34 rows for MiniMax H3. One
artifact has 256 bytes. A running generation waits for the PoC between two model calls and continues after it.

| Model | Nonces in one minute | `dist_threshold` |
| --- | --- | --- |
| Wan 2.2 T2V-A14B | About 2,800 on an H100 | 0.0145 |
| MiniMax H3 | 19,000 on a B200 | 0.024 |

A nonce is wrong when more than `dist_threshold` of its 2048 bits differ. The other values of `stat_test` are `p_mismatch`
0.25 and `fraud_threshold` 0.01. All of them are defaults of the plugin: do not send the values of a language model. For Wan
the two nodes were RTX 3090 engines with two attention codes and 256 nonces. With an input of 16 tokens this pair gave the
same difference as two GPU types. For H3 a B200 made 1024 nonces and an RTX 3090 checked them:

| Weights | Wan 2.2: different bits | Wrong nonces | MiniMax H3: different bits | Wrong nonces |
| --- | --- | --- | --- | --- |
| BF16 | 1.04% | 6% | 1.8% | 12% |
| int8 | 1.57% | 64% | 3.0% | 76% |
| FP8 | 3.4% | 100% | 4.3% | 100% |
| FP4 | not measured | | 8.5% | 100% |
| int4 | not measured | | 17% | 100% |

The compiler of the engine must stay on. An honest node with `--enforce-eager` rounds in another way and fails the test.

## Settings

| Variable | Default in the image | Meaning |
| --- | --- | --- |
| `MLNODE_VLLM_MODULE` | `gonka_video.serve` | Engine module |
| `VLLM_PYTHON_PATH` | `/opt/gonka-video/venv/bin/python` | Python of the engine |
| `MLNODE_HANG_GRACE_SEC` | `0` | The watchdog reads language model metrics, so it is off |
| `GONKA_VIDEO_STORE` | `/var/lib/gonka-video/store` | Records and videos |
| `GONKA_VIDEO_KEEP_HOURS` | `24` | Time for the MP4, the fingerprints and the commitment |
| `GONKA_VIDEO_KEEP_STATES_HOURS` | `2` | Time for the latents of all steps, 160 MB for one video. After the selection of a step only its latents stay |

To run a language model on this image set `MLNODE_VLLM_MODULE=vllm.entrypoints.openai.api_server`,
`VLLM_PYTHON_PATH=/usr/bin/python3.12` and `MLNODE_HANG_GRACE_SEC=120`.

One engine uses one GPU and runs one request at a time.
