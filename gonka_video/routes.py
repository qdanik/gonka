"""HTTP routes of the video node, added to the vLLM-Omni API server.

Inference and validation. The request is the native one of the engine; the engine runs it with its
own code, for any model:
  POST /v1/videos/committed                 the form of /v1/videos/sync; returns id, request, commitment
  GET  /v1/videos/committed/{id}            request and commitment
  GET  /v1/videos/committed/{id}/content    the MP4
  GET  /v1/videos/committed/{id}/tape       the record of the denoiser calls
  POST /v1/videos/validation                check a generation of another node
PoC, same protocol as the LLM node's backend:
  POST /api/v1/pow/init/generate, POST /api/v1/pow/generate, GET /api/v1/pow/generate/{id},
  GET  /api/v1/pow/status, POST /api/v1/pow/stop, GET /api/v1/pow/versions
"""
import asyncio
import hashlib
import os
import time
import uuid
from typing import Dict, List, Optional, Union

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel
from vllm_omni.entrypoints.openai.video.generation import helpers
from vllm_omni.entrypoints.openai.video.generation.helpers import VideoGenerationRequest, _parse_video_form
from vllm_omni.errors import OmniClientError

from videoval import poc
from videoval.check import pick_call
from videoval.media import decode_mp4, psnr

from . import store
from .worker import ORDER

router = APIRouter()
RPC_TIMEOUT = float(os.environ.get("GONKA_VIDEO_RPC_TIMEOUT", "3600"))
MIN_PSNR = float(os.environ.get("GONKA_VIDEO_MIN_PSNR", "20"))
MAX_RECORD = int(os.environ.get("GONKA_VIDEO_MAX_RECORD_MB", "4096")) << 20


async def rpc(app, method: str, *args) -> dict:
    out = await app.state.engine_client.collective_rpc(method=method, args=args, timeout=RPC_TIMEOUT)
    while isinstance(out, (list, tuple)):
        if not out:
            raise HTTPException(status_code=503, detail=f"{method}: no worker answered")
        out = out[0]
    if isinstance(out, dict) and "error" in out and (out.get("status") == "error" or out.get("supported") is False):
        raise HTTPException(status_code=500, detail=f"{method}: {out['error']}")
    return out


# ---------------------------------------------------------------- inference with a commitment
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
    request, item = ctx[0], uuid.uuid4().hex
    if any(x is not None for x in ctx[3:]):
        raise HTTPException(status_code=400, detail="uploaded references are not supported here")
    if request.seed is None:                                  # the validator needs the same start noise
        request.seed = int.from_bytes(os.urandom(4), "big") >> 1
    fields = request.model_dump(mode="json", exclude_none=True, exclude_unset=True) | dict(seed=request.seed)
    store.create(item)
    t0 = time.time()
    try:
        video = await run(raw, request, dict(mode="record", id=item))
        tape = store.read_json(item, "tape.json")
    except OmniClientError as e:
        store.remove(item)
        raise HTTPException(status_code=e.status_code, detail=e.message) from None
    except Exception:
        store.remove(item)
        raise
    commitment = dict(version=3, id=item, tape=tape["digest"], calls=tape["calls"], video=hashlib.sha256(video).hexdigest())
    store.write(item, "video.mp4", video)
    record = dict(id=item, model=tape["model"], request=fields, commitment=commitment, seconds=round(time.time() - t0, 3))
    store.write_json(item, "record.json", record)
    return record


def stored(item: str, name: str) -> bytes:
    try:
        return store.read(item, name)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"no {name} for {item}") from None


@router.get("/v1/videos/committed/{item}")
async def get_committed(item: str) -> Response:
    return Response(stored(item, "record.json"), media_type="application/json")


@router.get("/v1/videos/committed/{item}/content")
async def get_content(item: str) -> Response:
    return Response(stored(item, "video.mp4"), media_type="video/mp4")


@router.get("/v1/videos/committed/{item}/tape")
async def get_tape(item: str) -> Response:
    stored(item, "tape.json")
    for _ in range(600):                                     # the worker compresses it after the answer
        if os.path.exists(store.path(item, "tape.bin")):
            break
        await asyncio.sleep(0.1)
    return Response(await asyncio.to_thread(stored, item, "tape.bin"), media_type="application/octet-stream")


# ---------------------------------------------------------------- validation of another node
async def fetch(client: httpx.AsyncClient, url: str) -> bytes:
    parts, size = [], 0
    async with client.stream("GET", url) as r:
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"the executor returned {r.status_code} for {url}")
        async for part in r.aiter_bytes():
            size += len(part)
            if size > MAX_RECORD:
                raise HTTPException(status_code=502, detail="the record of the executor is too large")
            parts.append(part)
    return b"".join(parts)


class VideoCheck(BaseModel):
    request: dict
    commitment: dict
    executor_url: str
    call: Optional[Union[int, str]] = None                    # a call number, or "all" for the calibration
    min_psnr: Optional[float] = None


@router.post("/v1/videos/validation")
async def validate(body: VideoCheck, raw: Request) -> dict:
    """Runs the same request on this node. The denoiser calls come from the record of the executor,
    except one call that this node repeats. The video of this run must be the video of the executor."""
    c = body.commitment
    calls, call = int(c["calls"]), body.call
    if calls < 1:
        raise HTTPException(status_code=400, detail="the commitment has no calls")
    if call is None:
        call = pick_call(bytes.fromhex(os.environ["GONKA_VIDEO_SECRET"]), c["id"], calls)
    if call != "all" and not 0 <= int(call) < calls:
        raise HTTPException(status_code=400, detail="call out of range")
    try:
        request = VideoGenerationRequest(**body.request)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"wrong request: {e}") from None
    base = f"{body.executor_url}/v1/videos/committed/{c['id']}"
    async with httpx.AsyncClient(timeout=600) as client:
        video, tape = await asyncio.gather(fetch(client, f"{base}/content"), fetch(client, f"{base}/tape"))
    if hashlib.sha256(video).hexdigest() != c["video"]:
        return dict(valid=False, reason="the video does not agree with the commitment")
    item = uuid.uuid4().hex
    store.create(item)
    try:
        await asyncio.to_thread(store.write, item, "tape.bin", tape)
        order = dict(mode="check", id=item, digest=c["tape"], calls=calls, check=call if call == "all" else int(call))
        try:
            own = await run(raw, request, order)
        except Exception:
            if os.path.exists(store.path(item, "check.json")):          # the record failed, not the node
                return store.read_json(item, "check.json")
            raise
        res = store.read_json(item, "check.json")
    finally:
        store.remove(item)
    a, b = await asyncio.gather(asyncio.to_thread(decode_mp4, own), asyncio.to_thread(decode_mp4, video))
    same = psnr(a, b) if a.shape == b.shape else [0.0]
    res.update(psnr_min=round(min(same), 2), psnr_mean=round(sum(same) / len(same), 2))
    if min(same) < (MIN_PSNR if body.min_psnr is None else body.min_psnr):
        res.update(valid=False, reason=res["reason"] if res["valid"] is False else "the video is not the result of the record")
    return res


# ---------------------------------------------------------------- PoC
class PoCInit(BaseModel):
    block_hash: str
    block_height: int
    public_key: str
    node_id: int
    node_count: int
    group_id: int = 0
    n_groups: int = 1
    batch_size: int = poc.BATCH
    params: dict = {}
    url: Optional[str] = None


class Artifact(BaseModel):
    nonce: int
    vector_b64: str


class Validation(BaseModel):
    artifacts: List[Artifact]


class StatTest(BaseModel):
    dist_threshold: float = 0.04
    p_mismatch: float = 0.001
    fraud_threshold: float = 0.01


class PoCGenerate(BaseModel):
    block_hash: str
    block_height: int
    public_key: str
    node_id: int
    node_count: int
    nonces: List[int]
    params: dict = {}
    batch_size: int = poc.BATCH
    wait: bool = False
    url: Optional[str] = None
    validation: Optional[Validation] = None
    stat_test: Optional[StatTest] = None


mining: Dict = dict(task=None, config=None, start=0.0, total=0)
results: Dict[str, dict] = {}


async def post(url: str, payload: dict, attempts: int = 5) -> bool:
    async with httpx.AsyncClient(timeout=30) as client:
        for i in range(attempts):
            try:
                if (await client.post(url, json=payload)).status_code == 200:
                    return True
            except httpx.HTTPError:
                pass
            await asyncio.sleep(min(2 ** i, 10))
    return False


async def mine(app, cfg: PoCInit):
    offset, step, x = cfg.node_id + cfg.group_id * cfg.node_count, cfg.n_groups * cfg.node_count, 0
    meta = dict(public_key=cfg.public_key, block_hash=cfg.block_hash, block_height=cfg.block_height,
                node_id=cfg.node_id)
    while True:
        nonces = [offset + (x + i) * step for i in range(cfg.batch_size or poc.BATCH)]
        x += len(nonces)
        out = await rpc(app, "gv_poc_generate", cfg.block_hash, cfg.public_key, nonces, cfg.batch_size)
        mining["total"] += len(nonces)
        if cfg.url:
            await post(f"{cfg.url}/generated", dict(meta, artifacts=out["artifacts"], encoding=poc.ENCODING))


def mining_active() -> bool:
    return mining["task"] is not None and not mining["task"].done()


@router.post("/api/v1/pow/init/generate")
async def poc_init(body: PoCInit, raw: Request) -> dict:
    if mining_active():
        raise HTTPException(status_code=409, detail="Already generating")
    mining.update(config=body, start=time.time(), total=0, task=asyncio.create_task(mine(raw.app, body)))
    return {"status": "OK", "pow_status": {"status": "GENERATING"}}


@router.post("/api/v1/pow/stop")
async def poc_stop() -> dict:
    if mining_active():
        mining["task"].cancel()
        await asyncio.gather(mining["task"], return_exceptions=True)
    mining["task"] = None
    return {"status": "OK", "pow_status": {"status": "STOPPED"}}


@router.get("/api/v1/pow/status")
async def poc_status() -> dict:
    if not mining_active():
        return {"status": "IDLE", "config": None, "stats": None}
    cfg, elapsed = mining["config"], time.time() - mining["start"]
    return {"status": "GENERATING",
            "config": dict(block_hash=cfg.block_hash, block_height=cfg.block_height, public_key=cfg.public_key,
                           node_id=cfg.node_id, node_count=cfg.node_count, group_id=cfg.group_id,
                           n_groups=cfg.n_groups),
            "stats": dict(total_processed=mining["total"],
                          nonces_per_second=mining["total"] / elapsed if elapsed > 0 else 0)}


@router.get("/api/v1/pow/selftest")
async def poc_selftest(raw: Request) -> dict:
    """One nonce with and without block reflections (see gv_poc_selftest)."""
    return await rpc(raw.app, "gv_poc_selftest")


@router.get("/api/v1/pow/versions")
async def poc_versions() -> dict:
    """What MLNode asks its model process for. PoC calls are serialized with generation by the
    engine, so the node keeps serving while it validates."""
    import importlib.metadata as md

    def version(name):
        try:
            return md.version(name)
        except md.PackageNotFoundError:
            return "unknown"
    return {"vllm_version": version("vllm"), "vllm_omni_version": version("vllm-omni"),
            "gonka_video_version": version("gonka-video"), "poc_validation_inference": True}


async def run_generate(app, body: PoCGenerate, request_id: str) -> dict:
    if body.validation:
        if [a.nonce for a in body.validation.artifacts] != body.nonces:
            raise HTTPException(status_code=400, detail="validation.artifacts nonces must match nonces field")
        stat = (body.stat_test or StatTest()).model_dump()
        out = await rpc(app, "gv_poc_validate", body.block_hash, body.public_key,
                        [a.model_dump() for a in body.validation.artifacts], body.batch_size, stat)
        return dict(status="completed", request_id=request_id, artifacts=[], **out)
    out = await rpc(app, "gv_poc_generate", body.block_hash, body.public_key, body.nonces, body.batch_size)
    return dict(status="completed", request_id=request_id, artifacts=out["artifacts"], encoding=poc.ENCODING)


@router.post("/api/v1/pow/generate")
async def poc_generate(body: PoCGenerate, raw: Request) -> dict:
    request_id = str(uuid.uuid4())
    if body.wait:
        return await run_generate(raw.app, body, request_id)

    async def job():
        try:
            res = results[request_id] = await run_generate(raw.app, body, request_id)
        except Exception as e:  # noqa: BLE001
            results[request_id] = dict(status="failed", request_id=request_id, error=str(e))
            return
        if body.url:
            meta = dict(request_id=request_id, block_hash=body.block_hash, block_height=body.block_height,
                        public_key=body.public_key, node_id=body.node_id)
            keep = {k: v for k, v in res.items() if k not in ("status", "request_id")}
            await post(f"{body.url}/{'validated' if body.validation else 'generated'}", dict(meta, **keep))
    results[request_id] = dict(status="queued", request_id=request_id)
    mining.setdefault("jobs", set()).add(asyncio.create_task(job()))
    return {"status": "queued", "request_id": request_id, "queued_count": len(body.nonces)}


@router.get("/api/v1/pow/generate/{request_id}")
async def poc_result(request_id: str) -> dict:
    if request_id not in results:
        raise HTTPException(status_code=404, detail=f"Request {request_id} not found")
    return results[request_id]
