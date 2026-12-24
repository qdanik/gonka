# Video generation

A host can generate a video for an escrow. A video takes minutes and cannot be compared between two runs, so it skips the parts of the protocol that exist for text: streaming, logprobs and the validator's replay. It keeps the parts that move money: one nonce, the executor's receipt and its finish.

No signed message or state field was added for it. Hosts have one call of their own for it, `PayloadService.OpenVideo`, through which one [checks another's video](#how-another-host-checks-a-video).

## Flow

1. The escrow owner starts a nonce through the ordinary `SessionService.Chat`, with a video request as the prompt. The executor signs its receipt.
2. The host makes the video with one call to its ML node, which lasts until the video is done, and downloads the file. The owner may disconnect right after the receipt.
3. The owner polls `GET /sessions/{escrow}/videos/{nonce}` until the video is `completed` or `failed`.
4. The owner sends the same nonce again. The host answers from storage with the video's record and its `MsgFinishInference`. The record holds the file's SHA-256 and, in `request` and `commitment`, what the ML node says it made and its commitment to every step of that. The finish signs the hash of the record, so none of it can change later.
5. The owner reads the file from `GET /sessions/{escrow}/videos/{nonce}/content`.

A request is a video request when its body has a text `prompt` and no `messages`. The chat API of an ML node refuses such a body, so no chat request changes its meaning.

## Request

```json
{"model": "m", "prompt": "a cat on a roof", "width": 1280, "height": 720, "seconds": 5, "fps": 24, "max_tokens": 108000}
```

| Field | Rule |
| --- | --- |
| `model` | optional; the video is made with the model the inference is signed for |
| `prompt` | required, text |
| `width`, `height` | required, 16 to 4096 |
| `seconds` | required, 1 to 120 |
| `fps` | required, 1 to 120 |
| `max_tokens` | required, at least the price in tokens |
| `num_inference_steps` | optional, 3 to 100; the ML node cannot commit to a video of fewer |
| `guidance_scale` | optional, 0 to 20 |
| `seed` | optional, −9007199254740991 to 9007199254740991 (2^53 − 1) |
| `negative_prompt` | optional |

Any other field is refused, and so is a field in another spelling (`Max_Tokens`) or given twice: the reserve is checked by one JSON parser and the video is made by another, and both have to read the same request. The seed is bounded for the same reason: executor and validators read the canonical prompt, where a number is a float and a larger seed would become another one. The ML node's own API also takes image links, file paths and model weights, and a host must not follow those for a client. The ML node applies its own limits on top.

## Price

A video costs `width × height × fps × seconds / 1024` tokens, rounded up, at the escrow's token price. The example costs 108 000 tokens. The steps do not change the price, so their limit bounds what a video may cost the host. `max_tokens` reserves them, and the existing workload check refuses a start message that declares fewer than the body does.

The finish claims zero input tokens and the video's tokens as output. A video that was not made claims nothing, and the owner gets the whole reservation back.

## When a video is not made

The host always signs a finish, so a failed video is not a miss. The record then carries an `error` with a `code`:

| `code` | Reason |
| --- | --- |
| 400 | the request breaks a rule above, its prompts are too long for a record of 2 MiB, or the ML node refused it with 400 or 422 |
| 429 | the host is already generating `DEVSHARD_MAX_RUNNING_VIDEOS` videos |
| 500 | the host cannot read what it keeps about its videos |
| 502 | the ML node failed, has no video plugin, broke the connection, made the video for another request than the owner's, lost it, did not hand over a whole file in 12 tries, or returned an empty one or one over 512 MiB; or the host could not write the file, or restarted before the video was made |
| 504 | the video took longer than the host's `DEVSHARD_VIDEO_GENERATION_TIMEOUT`, or the escrow's session ended first |

The owner reads the same reason from `GET /sessions/{escrow}/videos/{nonce}`. With `code` 400 the message may be the ML node's own words, which the owner needs to correct the request. With any other code it is a text of the host that names no endpoint or path, and the host's log has the status and the length of the ML node's message, but not its words, because they may quote the prompt.

The same video is never started twice. Only an ML node that cannot be reached, or that answers 503 because it has no engine ready, passes the request on to another node. After any other error the first node may still be working on it, so the video ends as failed.

## No execution timeout

The escrow's execution timeout, 32 minutes by default, does not end a video. A host may take as long as it needs, unless its operator sets `DEVSHARD_VIDEO_GENERATION_TIMEOUT`.

- **While the video is made.** Past the timeout other hosts may still be asked to vote a miss. They ask the executor, and it answers with the prompt of the video it is making. A voter compares that prompt with the hash the nonce committed to and rejects the timeout. A host that does not answer, or that no longer makes the video, gets the miss.
- **When the owner ends the session.** The executor stops the video and signs a finish at zero cost. Before the last finalize round the owner asks for votes on every video still open: a host that answers has its finish recorded, no pay and no miss, and a silent one gets the miss. When the owner has to settle while the video is younger than the timeout, no vote is possible yet, and a silent host is paid in full.
- **After the finish.** A finished video stays open until the settlement, so there is time to check it however long it took ([inference-lifecycle.md](./inference-lifecycle.md#4-seal-triggers--when-an-inference-leaves-live-ram)).

## Reading a video

| Request | Answer |
| --- | --- |
| `GET /sessions/{escrow}/videos/{nonce}` | `status`, `progress` in percent, and `bytes` and `sha256` or `error` when finished |
| `GET /sessions/{escrow}/videos/{nonce}/content` | the MP4, whole or by `Range`; 404 until the video is finished |
| `DELETE /sessions/{escrow}/videos/{nonce}` | 204; 409 while the video is being generated, and for an `interrupted` one until its nonce is sent again and the video finishes, or its retention ends |

`status` is `queued`, `in_progress`, `completed`, `failed` or `interrupted`. Only the escrow's creator gets an answer, also after settlement.

The request has no body, so the owner signs the method and the path below the session instead, for example `GET /videos/42/content`:

```text
message   = sha256(escrow_id || "GET /videos/42/content" || timestamp as 8 bytes, big-endian)
signature = secp256k1 signature over sha256(message), 65 bytes with the recovery id
```

| Header | Value |
| --- | --- |
| `X-Devshard-Signature` | the signature in hex |
| `X-Devshard-Timestamp` | the same timestamp, in Unix seconds, at most 30 seconds off the host's clock |

In Go, `video.SignedTarget` builds the text and `transport.SignRequest` signs it.

## Restarts

The host keeps the video's job in `<data-dir>/videos` and touches the file while it works on the video. After a restart nobody touches it, and two minutes later its status is `interrupted`. The owner sends the nonce again. If the ML node had finished the video, the host downloads it and signs the record it would have signed before. If not, the video fails at no cost: the ML node may still be making it, and the host cannot reach that call any more. While another process of the host still works on it, for example the old one during a rolling update, the nonce starts nothing.

A restart also loses a finish that no diff carries yet. The host rebuilds it from the stored response when another host asks about the execution timeout, so a finished video is no miss and nobody has to send the prompt again ([inference-lifecycle.md](./inference-lifecycle.md#8-a-restarted-executor-rebuilds-a-lost-finish)). Two cases still end in the execution timeout: the video was still being made and its nonce is not sent again, because the job on disk keeps no prompt; or the host stopped after it recorded the video and before it stored the response. The first also gets the miss when hosts vote after the timeout and before its nonce is sent again.

Each replica of a host keeps its own videos. The routers send every request of an escrow to one replica, so the owner finds a video where it was made. When that replica is gone for good or the escrow moves to another one, the video is lost: the other replica answers 404, and a finish that was not signed yet ends in the execution timeout. A finish that was signed stays valid, and so does its price.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `DEVSHARD_MAX_RUNNING_VIDEOS` | `2` | videos one process generates at once; `0` refuses every video |
| `DEVSHARD_VIDEO_RETENTION` | `24h` | how long a finished video is kept, at least `3h`, so that the host still knows how old a video is while others check it |
| `DEVSHARD_VIDEO_GENERATION_TIMEOUT` | none | the longest a video may take, for example `6h`, counted from the order. A longer one fails at no cost. Unset means no limit |
| `DEVSHARD_ML_CALLBACK_URL` | none | where this host's ML nodes reach it, to [check other hosts' videos](#how-another-host-checks-a-video); `http` or `https`. Without it none is checked |

Expired videos are removed when a new video starts and when the epoch changes. The Compose files in `deploy/join` pass these variables on to `devshardd`, and `config.env.template` shows them.

A host that makes or checks videos also needs these. They are in `config.env.template` as well:

| Variable | Default | Set it to | Why |
| --- | --- | --- | --- |
| `MLNODE_PROXY_READ_TIMEOUT_SEC` on the ML node | `900` | `172800` | its proxy gives up on an engine that sends nothing for so many seconds, and a video is one silent call. `0` fails every call at once |
| `NODE_MANAGER_LOCK_TTL_SECONDS` on the API | `1200` | `172800` | the node is locked for the whole call, and after so many seconds a busy node looks free. The price: after a crash of the host process the slot stays taken until the API container restarts |
| `GONKA_VIDEO_KEEP_HOURS` on the ML node | `3` | `3` | how long the plugin keeps the steps of a video for the hosts that check it. With less, an honest host can lose a vote. More only takes disk space, because no host opens [an older video](#an-executor-that-does-not-open-its-video) |
| `GONKA_VIDEO_STORE` on the ML node | `/var/lib/gonka-video/store` | a folder on a volume | where it keeps them. Without a volume they are lost when the container is recreated |

172800 seconds are 48 hours, and no escrow lives longer. `nginx.conf` in `deploy/join` waits 48 hours too; a host with its own copy has to change it there.

## What the ML node has to serve

The host calls the video plugin for [vLLM-Omni](https://docs.vllm.ai/projects/vllm-omni/en/latest/serving/videos_api/) at the endpoint the node manager gives for the model:

| Call | Use |
| --- | --- |
| `POST /v1/videos/committed` | answers when the video is done. Multipart form with `model`, `prompt`, `size`, `aspect_ratio`, `seconds`, `fps` and the optional fields; returns `request`, the fields the video was made with, and `commitment` with its `id` and `root`. `aspect_ratio` is the named ratio closest to the size: MiniMax H3 requires one and still follows the size |
| `GET /v1/videos/committed/{id}/content` | the MP4 |
| `POST /v1/videos/committed/{id}/open`, `/reveal` | one step of a finished video, for the host that checks it |
| `POST /v1/videos/validation` | checks one step of another host's video |

A node without the plugin answers 404 or 405, and the video fails at no cost. There is no fallback to `/v1/videos`, because a video without a commitment could never be checked. `progress` stays 0 until the video is done.

The host compares `request` with what it sent before it signs. The node may add only `num_outputs_per_prompt` with the value 1, and a `seed` when the owner gave none. The plugin has no call that stops or deletes a video: it removes its records by itself, and one that ran out of time keeps the GPU busy until it is done.

The node stays locked and silent for the whole generation, so it needs longer [time limits](#settings) than a node for texts.

## How another host checks a video

A validator first reads the video's record. It votes invalid when the finish claims other tokens than the video costs, claims any for a video that was not made, or stored something that is no video record. This spends no [validation credit](./validation-credits.md).

Then it checks one step of the generation on its own ML node, with `POST /v1/videos/validation` of the same plugin:

1. It compares `request` in the record with the signed prompt. Another step count, size or seed makes the video a false one.
2. It takes the random value that picks the step from the owner's signature on the diff with the finish, so the executor could not know it when it signed.
3. It gives its ML node a one-time address on itself, `<DEVSHARD_ML_CALLBACK_URL>/devshard/<version>/video-relay/<token>`. The ML node asks there for the step, and the host passes the question to the executor's host over their signed connection (`PayloadService.OpenVideo`).
4. The ML node computes the step again and answers `valid` or not, by the limits for the model in `cmd/devshardd/video/limits.go`.

| Result | What follows |
| --- | --- |
| valid | a valid vote |
| not valid | logged as `a video failed its check, and no vote follows`. The constant `isInvalidVideoVoted` in `cmd/devshardd/app.go` turns it into an invalid vote; see [below](#before-an-invalid-check-counts) |
| the executor's host does not open the video | tried again; an invalid vote with the reason `video_not_opened` when it still fails [near the end of the time it has for that](#an-executor-that-does-not-open-its-video) |
| anything else | no vote and no miss. The running host does not try this video again by itself; after a restart, or through a stale lease, it can be checked once more |

"Anything else" includes an ML node that failed or has no plugin, a model without limits and a check that took over 30 minutes. A check that no ML node took is tried again later, and so is one for which the host could not read its diffs.

- **On demand.** The escrow's owner can ask a host to validate a video ([inference-lifecycle.md](./inference-lifecycle.md#on-demand-validation)), and the validation is the same as a sampled one. Without a vote the host answers `CANNOT_VALIDATE`, and the owner asks the next one. An on-demand validation that ends so does not replace the host's own sampled validation, which still runs once.
- **Address.** Without `DEVSHARD_ML_CALLBACK_URL` a host checks no videos and says so once when it starts. It then does not compare `request` with the signed prompt either, only the tokens the finish claims. The host process listens on loopback only, so the address is the one of its versiond, and the ML node must be able to reach it. Each replica needs its own address, because a token is known only to the process that made it. `docker-compose.yml` sets `http://versiond:8080`; `versiond2` and further replicas have none and check no videos until you give them one. ML nodes stay closed to the outside.
- **Relay.** A token is 32 random bytes and allows one opening and one reveal for one video and one random value, while the check runs. Anything else gets 404. The relay waits up to 5 minutes for an executor that has not seen its own finish yet.
- **Executor.** It opens only its own finished videos, only for members of the escrow's group, one call at a time each and about 20 a minute, and only with the right random value. An opening has at most 512 MiB, and no host collects it in memory.
- **Load.** One process checks one video at a time: the next drawn check waits, and a request for another video is answered `NO_CREDIT`. Text validation goes on. The check holds the ML node's lock, so a node that only checks videos needs the same [time limits](#settings). With one video GPU set `DEVSHARD_MAX_RUNNING_VIDEOS=1` and let the node take 3 requests at once, so that a check can wait in the engine's queue.

### An executor that does not open its video

A host has to hand over the opened step of a video it was paid for. It is at fault when its host cannot be reached, refuses the call, has lost the steps of a video made in the last 3 hours, or breaks the opening or the reveal off. The checking host knows this from its relay, so a failure of its own ML node or its own connections is never held against the executor.

An honest executor may be away for a while, for example during a restart. So the check is tried again about every 5 minutes, and only a try that fails in the last 20 minutes of the time to open the video becomes an invalid vote. That time is the seal grace of the escrow, an hour by default and never more than 3 hours, counted from the moment the checking host stored the diff with the finish. After it a video that is not opened gets no vote. `isInvalidVideoVoted` has no part in this: it is only about a step that is wrong. A failed try costs no validation credit.

An executor may also be too late through no fault of its own. In an escrow without requests the checking host can store the finish hours after the video was made, and the ML node drops the steps after 3 hours. So the executor's host refuses to open a video that was made more than 3 hours ago, or that it keeps nothing about. The checking host then gives no vote and does not try again.

The same holds when the executor cannot be reached for the signed prompt and record of a model that has limits in `limits.go`. Prompts or records that do not match their hashes get an invalid vote at once, like for text.

An opening does not wait for a video that is being made: the plugin reads the steps from its store and not through the engine. It has to [keep them](#settings) for those 3 hours.

### Before an invalid check counts

`isInvalidVideoVoted` stays off until all of these hold:

- Runs on real GPUs show that honest videos pass with the limits in `limits.go`, on the same and on other GPU types.
- A checking node that runs out of memory is told apart. The plugin answers `valid: false` for it today, as for a false video, so an honest executor would get an invalid vote.
- Every step of an honest video passes on every supported GPU type, or the random value no longer depends on the owner alone: the owner can sign the diff with the finish again until the value picks the step with the smallest margin.
- Every ML node uses the same steps and guidance when the client leaves them out, or the host always sends both: today the node's defaults apply, and two honest nodes with different ones disagree.
- It is decided what a finished video without a commitment costs: today it gets no verdict, so this check could only turn against a host that takes part. The same goes for an executor that [refuses the random value or calls its video too old](#what-nobody-checks).
- The plugin's reasons are sorted into the executor's fault and "cannot tell": today every `valid: false` counts as a false video, even when the reason lies with the checking node.

## What nobody checks

- **The file.** Nothing proves that the MP4 shows what the ML node computed. The owner sees it, no host does. The video is still no secret from the group: every member, not only the hosts picked to check it, can read the signed request with its seed and open the latents of the picked step, and so can compute the video again.
- **The other steps.** One check sees one step, so a host that skips one step of 40 is caught about once in 40 checks.
- **A finish at the last moment.** A host can say that it is still making a video until the settlement, and then sign a finish at the full price that nobody has time to check. That costs it one of its places for videos all that time.
- **Some ways not to open a video.** The log of the checking host names the executor, but no vote follows when it answers that the random value is another one, because an owner who signs the diff with the finish twice makes an honest executor say the same. No vote follows when it answers that the video is older than 3 hours or unknown to it: that is [true for an honest host](#an-executor-that-does-not-open-its-video) at times, and nobody can tell when a dishonest one says it. None follows either when a message has begun and then does not end within 5 minutes, because the line or the checking ML node may be slow, or when a whole message makes no sense, as long as `isInvalidVideoVoted` is off. An escrow that gets no requests in the last 20 minutes of the time to open a video starts no try there.
