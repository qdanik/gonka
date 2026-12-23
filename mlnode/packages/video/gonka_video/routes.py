"""Inference with a commitment, and the validation of another node. The engine runs each request with its own code.

POST /v1/videos/committed                  the form of /v1/videos/sync; returns id, request, commitment
GET  /v1/videos/committed/{id}             the same answer again
GET  /v1/videos/committed/{id}/content     the MP4
POST /v1/videos/committed/{id}/open        the data for the selected round
POST /v1/videos/committed/{id}/reveal      the closed fingerprints of this round, after the answer of the validator
POST /v1/videos/validation                 check one round of a generation of another node
"""

import asyncio
import hashlib
import json
import os
import threading
import time
import uuid
from typing import Annotated

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field
from vllm_omni.entrypoints.openai.video.generation import helpers
from vllm_omni.entrypoints.openai.video.generation.helpers import VideoGenerationRequest, _parse_video_form
from vllm_omni.errors import OmniClientError

from . import store
from .commit import Refused
from .record import Generation, Opening
from .verdict import Limits, decide, judge
from .worker import ORDER

router = APIRouter()
MAX_REPLY = 512 << 20
LOCK = threading.Lock()  # some validators can open one generation at the same time
Hex = Annotated[str, Field(pattern="^([0-9a-f]{2})+$")]


async def run(raw: Request, request: VideoGenerationRequest, order: dict) -> bytes:
    """The usual generation of the engine, with an order for the worker. Returns the MP4."""
    handler = helpers.Omnivideo(raw)
    if handler is None:
        raise HTTPException(status_code=503, detail="the video handler is not ready")
    handler.set_stage_configs_if_missing(helpers._resolve_video_runtime_context(raw)[1])
    order = dict(order, key=os.environ["GONKA_VIDEO_SECRET"])
    request = request.model_copy(update=dict(extra_params={**(request.extra_params or {}), ORDER: order}))
    return bytes((await handler.generate_video_bytes(request, f"gonka-{uuid.uuid4().hex}"))[0])


@router.post("/v1/videos/committed")
async def create_committed(raw: Request, ctx: tuple = Depends(_parse_video_form)) -> dict:
    t0, item, request = time.time(), uuid.uuid4().hex, ctx[0]
    if any([*ctx[3:], *request.__pydantic_private__.values()]):  # uploads are not in the JSON of the request
        raise HTTPException(status_code=400, detail="images, video and audio as input are not supported here")
    if request.seed is None:  # the validator needs the same start noise
        request.seed = int.from_bytes(os.urandom(4), "big") >> 1
    fields = request.model_dump(mode="json", exclude_none=True, exclude_unset=True) | dict(seed=request.seed)
    store.create(item)
    try:
        store.write(item, "video.mp4", await run(raw, request, dict(mode="record", id=item, request=fields)))
        root = (await asyncio.to_thread(Generation, item)).root
    except Exception as e:
        store.remove(item)
        if isinstance(e, OmniClientError):
            raise HTTPException(status_code=e.status_code, detail=e.message) from None
        raise
    seconds = round(time.time() - t0, 3)
    record = dict(id=item, request=fields, commitment=dict(id=item, root=root), seconds=seconds)
    store.write(item, "record.json", json.dumps(record).encode())
    return record


def stored(item: str, name: str) -> bytes:
    if not store.has(item, "record.json"):
        raise HTTPException(status_code=404, detail=f"no generation {item}")
    return store.read(item, name)


@router.get("/v1/videos/committed/{item}")
async def get_committed(item: str) -> Response:
    return Response(stored(item, "record.json"), media_type="application/json")


@router.get("/v1/videos/committed/{item}/content")
async def get_content(item: str) -> Response:
    return Response(stored(item, "video.mp4"), media_type="video/mp4")


class Open(BaseModel):
    randomness: Hex


class Reveal(Open):
    answer: Hex  # SHA-256 of the fingerprints of the validator


@router.post("/v1/videos/committed/{item}/open")
def open_round(item: str, body: Open) -> Response:
    """The first call selects the round of this generation for all validators."""
    rnd = bytes.fromhex(body.randomness)
    with LOCK:
        if not store.has(item, "randomness"):
            stored(item, "record.json")
            store.write(item, "randomness", rnd)
        if stored(item, "randomness") != rnd:
            raise HTTPException(status_code=409, detail="another round of this generation is already open")
        return Response(Generation(item).open(rnd), media_type="application/octet-stream")


@router.post("/v1/videos/committed/{item}/reveal")
def reveal(item: str, body: Reveal) -> Response:
    rnd = bytes.fromhex(body.randomness)
    if not store.has(item, "randomness") or stored(item, "randomness") != rnd:
        raise HTTPException(status_code=409, detail="this round is not open")
    store.write(item, f"answer-{body.answer[:64]}", b"")  # shows that the validator had an answer before
    return Response(Generation(item).reveal(rnd), media_type="application/octet-stream")


async def ask(client: httpx.AsyncClient, url: str, body: dict) -> bytes:
    data = bytearray()
    try:
        async with client.stream("POST", url, json=body) as r:
            async for part in r.aiter_bytes():
                data += part
                if len(data) > MAX_REPLY:
                    raise Refused("the reply of the executor is too large")
    except httpx.HTTPError as e:
        raise HTTPException(status_code=502, detail=f"no reply from the executor: {type(e).__name__}") from None
    if r.status_code != 200:
        raise HTTPException(status_code=502, detail=f"the executor returned {r.status_code}: {bytes(data[:200])!r}")
    return bytes(data)


class Commitment(BaseModel):
    id: Hex
    root: Hex


class VideoCheck(BaseModel):
    request: dict
    commitment: Commitment
    executor_url: str
    randomness: Hex | None = None  # from the chain, after the commitment. None: this node makes it
    limits: dict[str, float] = {}  # from the chain, for this model


@router.post("/v1/videos/validation")
async def validate(body: VideoCheck, raw: Request) -> dict:
    """Runs one round of the same request on the model of this node, from the state of the executor."""
    try:
        request, limits = VideoGenerationRequest(**body.request), Limits(**body.limits)
    except (TypeError, ValueError) as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    t0, item, root, rnd = time.time(), uuid.uuid4().hex, body.commitment.root, body.randomness or os.urandom(32).hex()
    url, result = f"{body.executor_url.rstrip('/')}/v1/videos/committed/{body.commitment.id}", {}
    store.create(item)
    try:
        async with httpx.AsyncClient(timeout=600) as client:
            data = await ask(client, f"{url}/open", dict(randomness=rnd))
            theirs = await asyncio.to_thread(Opening, data, root, body.request, bytes.fromhex(rnd))
            result.update(round=theirs.k, rounds=len(theirs.rows))
            store.write(item, "opening.bin", data)
            try:
                await run(raw, request, dict(mode="check", id=item, root=root, request=body.request, randomness=rnd))
            except Exception:
                if not store.has(item, "check.json"):  # this node failed, not the record
                    raise
            check = json.loads(store.read(item, "check.json"))
            if check["reason"]:
                raise Refused(check["reason"])
            answer = store.read(item, "answer.bin")
            result["answer"] = hashlib.sha256(answer).hexdigest()  # goes to the executor before the reveal
            closed = await ask(client, f"{url}/reveal", dict(randomness=rnd, answer=result["answer"]))
        numbers = await asyncio.to_thread(judge, theirs, check["chain"], answer, closed)
        result.update(numbers, received_bytes=len(data) + len(closed), reasons=decide(numbers, limits))
    except Refused as e:
        result["reasons"] = [str(e)]
    finally:
        store.remove(item)
    return dict(result, valid=not result["reasons"], seconds=round(time.time() - t0, 3))
