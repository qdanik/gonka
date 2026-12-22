# Video node: inference, inference validation and PoC for video diffusion

A second model engine for MLNode: vLLM-Omni 0.34 with this plugin. It adds three functions to the
engine: inference with a commitment, validation of the inference of another node, and PoC.

MLNode is not changed. It starts the engine named by `MLNODE_VLLM_MODULE`, sends `/v1/*` to it and
sends its PoC routes to `/api/v1/pow/*`.

## Inference validation

The validation has no code for a specific model. It is the method that the network uses for language
models: the validator runs **the same request on the same engine** with the outputs of the executor
in place of its own, and compares.

| | Language model | Video model |
| --- | --- | --- |
| Request | Prompt, parameters, `seed` | Prompt, parameters, `seed` |
| What the executor records | The tokens | What the denoiser returned at each call |
| What the validator runs | The same request with the tokens of the executor | The same request with the outputs of the executor |
| What it compares | Its own choice at each position | Its own output at one secret call |

The engine does all other work with its own code: the text encoder, the noise from the seed, the noise
schedule, the guidance, the sampler, the decode, the MP4. The plugin stands at one point that all
models have: the call of the denoiser. vLLM-Omni names the denoiser modules of each pipeline
(`_dit_modules`). The plugin does not know the sampler, the noise levels, or the layout of the latent.

**Executor.** `POST /v1/videos/committed` takes the form of the engine route `/v1/videos/sync`.

1. The engine generates the video in the usual way.
2. The plugin copies the output of each denoiser call and rounds it to 8 bits in blocks of 1024 values.
3. The answer has the commitment: a hash of the record, the number of calls, and a hash of the MP4.

**Validator.** `POST /v1/videos/validation` takes the request, the commitment and the address of the
executor.

1. It gets the record and the MP4, and makes sure that they agree with the commitment.
2. It selects one call with its secret. The executor cannot know this call.
3. It sends the same request to its own engine. All denoiser calls return the values of the record and
   cost nothing. The selected call runs on the model of the validator.
4. The result is valid when all these conditions are true:
   - the engine made the same number of calls as the record has;
   - the output of the selected call agrees with the record: the relative difference is below the limit;
   - the start noise of the request is still in the input of each call, thus the record does not go
     over to an earlier video;
   - the video of this run is the video of the executor (PSNR at least 20 dB in each frame).

**Limits.** One file for each model, made by `scripts/calibrate.py`: honest generations where the
validator repeats all calls. Each position in the generation has its own limit, because the honest
difference is large in the first and last calls. The files are data; the program that makes them is the
same for all models. The file has the name of the model: the last part of its Hugging Face id, or of the
model folder (`Wan2.2-T2V-A14B-Diffusers.json`). With no file the answer has `valid: null` and the
measured values.

A new model needs a limits file and nothing else, if the engine calls the denoiser as a function of its
inputs. Models that keep a state between the calls (a KV cache, autoregressive video) are not supported.

## PoC

A nonce is a chain of four transformer calls on inputs made from the nonce seed. A per-nonce vector
reflects the output of each block. The artifact is the sign bits of each call. PoC needs a small
adapter for each model family (`gonka_video/poc_models.py`: Wan, MiniMax H3).

## Layout

| Path | Contents |
| --- | --- |
| `videoval/replay.py` | Record and replay of the denoiser calls |
| `videoval/tape.py` | The record: rounding, hash, file format |
| `videoval/check.py` | Limits, calibration, verdict |
| `videoval/poc.py`, `reflect.py`, `media.py` | PoC chain, block reflections, comparison of two MP4 files |
| `gonka_video/` | vLLM-Omni integration: worker extension, HTTP routes, files, `python -m gonka_video.serve` |
| `gonka_video/limits/` | Limits files |
| `tests/` | CPU tests. The same code checks three toy pipelines: guidance with two calls, two experts with a multistep sampler, video and audio with a stochastic sampler |
| `scripts/` | `run-node.sh`, `test-node.py`, `calibrate.py`; `build-image.sh`, `run-mlnode.sh`, `test-mlnode.py` for the MLNode image |
| `experiments/` | Measurement scripts of 17 and 21 December 2026. They need the plugin at commit `46a3c88` |

## Routes added to the engine

| Route | Purpose |
| --- | --- |
| `POST /v1/videos/committed` | Generate. The form of `/v1/videos/sync`; returns `id`, `request`, `commitment` |
| `GET /v1/videos/committed/{id}` | Request and commitment |
| `GET /v1/videos/committed/{id}/content` | The MP4 |
| `GET /v1/videos/committed/{id}/tape` | The record |
| `POST /v1/videos/validation` | Check a generation. `{"request", "commitment", "executor_url"}`; `call` selects a call number or `"all"` |
| `/api/v1/pow/init/generate`, `generate`, `generate/{id}`, `status`, `stop`, `versions` | PoC, MLNode backend protocol |
| `GET /api/v1/pow/selftest` | One nonce with and without reflections |

## Run

```bash
python -m gonka_video.serve --model /models/Wan2.2-T2V-A14B-Diffusers --port 5001 --max-num-seqs 1

curl -X POST localhost:5001/v1/videos/committed -F prompt="A red fox running through deep snow" \
  -F size=832x480 -F num_frames=33 -F num_inference_steps=40 -F guidance_scale=4.0 -F guidance_scale_2=3.0 \
  -F flow_shift=12.0 -F seed=0

curl -X POST localhost:5001/v1/videos/validation -H 'Content-Type: application/json' \
  -d '{"request": {...}, "commitment": {...}, "executor_url": "http://executor:5001"}'
```

MiniMax H3: the engine reads the partition `FL2VA/` of the model repository; add
`--task-type fl2va --trust-remote-code`. A request needs `aspect_ratio`, 4 to 15 seconds and 24 fps.

| Variable | Default | Meaning |
| --- | --- | --- |
| `GONKA_VIDEO_STORE` | `/tmp/gonka-video-store` | Records and videos |
| `GONKA_VIDEO_KEEP_HOURS` | `72` | Older records are removed |
| `GONKA_VIDEO_LIMITS` | `gonka_video/limits/` | A limits file, or a folder of them |
| `GONKA_VIDEO_SECRET` | random | Hex secret for the selection of the call |
| `GONKA_VIDEO_MIN_PSNR` | `20` | Limit for the comparison of the videos, dB |
| `GONKA_VIDEO_MAX_RECORD_MB` | `4096` | Largest record that a validator accepts |

## Measured

RESULTS

## Limits

- The limits files come from one GPU type. The honest difference between GPU types is not measured with
  this method. Executor and validator must run the same engine version.
- A model with guidance makes two denoiser calls in each step, thus its record has two entries for each step.
- The validator downloads the full record.
- 8-bit weights are near the honest difference, see the table.
- The check compares the frames of the two videos, not the audio.
- Requests with uploaded images, video or audio are refused by `/v1/videos/committed`.
- One request at a time (`--max-num-seqs 1`), one GPU for one engine. Step execution, the denoise graph
  option and the step caches of the engine must stay off.
- The chain and devshard do not call these routes.
