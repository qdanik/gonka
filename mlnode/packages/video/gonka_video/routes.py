"""Inference with a commitment, and the validation of another node. The engine runs each request with its own code.

POST   /v1/videos/committed                put a request in the queue: the form of /v1/videos/sync
GET    /v1/videos/committed/{id}           status, step, commitment
GET    /v1/videos/committed/{id}/content   the MP4
DELETE /v1/videos/committed/{id}           stop the generation, delete its files
POST   /v1/videos/committed/{id}/open      the data for the selected round
POST   /v1/videos/committed/{id}/reveal    the closed fingerprints of this round, after the answer of the validator
POST   /v1/videos/validation               check one round of a generation of another node
"""

import asyncio
import contextlib
import hashlib
import json
import os
import threading
import time
import uuid
from typing import Annotated

import httpx
from fastapi import APIRouter, Depends, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from vllm_omni.entrypoints.openai.video.generation.helpers import VideoGenerationRequest, _parse_video_form

from . import jobs, store
from .commit import Refused
from .record import Generation, Opening
from .verdict import Limits, decide, judge

MAX_REPLY = 512 << 20
LOCK = threading.Lock()  # some validators can open one generation at the same time
Hex = Annotated[str, Field(pattern="^([0-9a-f]{2})+$")]


@contextlib.asynccontextmanager
async def lifespan(app):
    worker = asyncio.create_task(jobs.work(app))
    yield
    worker.cancel()


router = APIRouter(lifespan=lifespan)


@router.post("/v1/videos/committed", status_code=202)
def create_committed(ctx: tuple = Depends(_parse_video_form)) -> dict:
    request, item = ctx[0], uuid.uuid4().hex
    if any([*ctx[3:], *request.__pydantic_private__.values()]):  # uploads are not in the JSON of the request
        raise HTTPException(status_code=400, detail="images, video and audio as input are not supported here")
    if request.seed is None:  # the validator needs the same start noise
        request.seed = int.from_bytes(os.urandom(4), "big") >> 1
    fields = request.model_dump(mode="json", exclude_none=True, exclude_unset=True) | dict(seed=request.seed)
    store.create(item, dict(mode="record", request=fields))
    store.put(item)
    return store.state(item)


@router.get("/v1/videos/committed/{item}")
def get_committed(item: str) -> dict:
    if (state := store.state(item)) is None:
        raise HTTPException(status_code=404, detail=f"no generation {item}")
    return state


def ready(item: str):
    if get_committed(item)["status"] != "completed":
        raise HTTPException(status_code=409, detail="the generation is not complete")


@router.get("/v1/videos/committed/{item}/content")
def get_content(item: str) -> FileResponse:
    """A player can get a part of the file with the header `Range`."""
    ready(item)
    return FileResponse(store.path(item, "video.mp4"), media_type="video/mp4")


@router.delete("/v1/videos/committed/{item}")
def delete_committed(item: str) -> dict:
    """The generation stops at its next step, because its files are gone."""
    get_committed(item)
    store.remove(item)
    return dict(id=item, deleted=True)


class Open(BaseModel):
    randomness: Hex


class Reveal(Open):
    answer: Hex  # SHA-256 of the fingerprints of the validator


@router.post("/v1/videos/committed/{item}/open")
def open_round(item: str, body: Open) -> Response:
    """The first call selects the round of this generation for all validators."""
    ready(item)
    rnd = bytes.fromhex(body.randomness)
    with LOCK:
        if not store.has(item, "randomness"):
            store.write(item, "randomness", rnd)
        if store.read(item, "randomness") != rnd:
            raise HTTPException(status_code=409, detail="another round of this generation is already open")
        try:
            return Response(Generation(item).open(rnd), media_type="application/octet-stream")
        except FileNotFoundError:
            raise HTTPException(status_code=410, detail="the latents of this generation are deleted") from None


@router.post("/v1/videos/committed/{item}/reveal")
def reveal(item: str, body: Reveal) -> Response:
    ready(item)
    rnd = bytes.fromhex(body.randomness)
    if not store.has(item, "randomness") or store.read(item, "randomness") != rnd:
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
async def validate(body: VideoCheck) -> dict:
    """Runs one round of the same request on the model of this node, from the state of the executor."""
    try:
        VideoGenerationRequest(**body.request)
        limits = Limits(**body.limits)
    except (TypeError, ValueError) as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    t0, item, root, rnd = time.time(), uuid.uuid4().hex, body.commitment.root, body.randomness or os.urandom(32).hex()
    url, result = f"{body.executor_url.rstrip('/')}/v1/videos/committed/{body.commitment.id}", {}
    try:
        async with httpx.AsyncClient(timeout=600) as client:
            data = await ask(client, f"{url}/open", dict(randomness=rnd))
            theirs = await asyncio.to_thread(Opening, data, root, body.request, bytes.fromhex(rnd))
            result.update(round=theirs.k, rounds=len(theirs.rows))
            store.create(item, dict(mode="check", request=body.request, root=root, randomness=rnd))
            store.write(item, "opening.bin", data)
            store.put(item, first=True)
            if (job := await jobs.done(item))["status"] == "failed":  # this node failed, not the record
                raise HTTPException(status_code=500, detail=job["error"])
            check = json.loads(store.read(item, "check.json"))
            if check["reason"]:
                raise Refused(check["reason"])
            answer = store.read(item, "answer.bin")
            result["answer"] = hashlib.sha256(answer).hexdigest()  # goes to the executor before the reveal
            closed = await ask(client, f"{url}/reveal", dict(randomness=rnd, answer=result["answer"]))
        numbers = await asyncio.to_thread(judge, theirs, check["chain"], answer, check["noise"], closed)
        result.update(numbers, received_bytes=len(data) + len(closed), reasons=decide(numbers, limits))
    except Refused as e:
        result["reasons"] = [str(e)]
    finally:
        store.remove(item)
    return dict(result, valid=not result["reasons"], seconds=round(time.time() - t0, 3))
