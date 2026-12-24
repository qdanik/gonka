"""The PoC routes that MLNode calls on its engine, with the same protocol as the text engine."""

import asyncio
import importlib.metadata
import time
import uuid

import httpx
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from . import poc_queue

router = APIRouter(prefix="/api/v1/pow")
mining: dict = dict(task=None, config=None, start=0.0, total=0)
results: dict[str, dict] = {}
jobs: set = set()


class PoCBase(BaseModel):
    block_hash: str
    block_height: int
    public_key: str
    node_id: int
    node_count: int
    url: str | None = None


class PoCInit(PoCBase):
    group_id: int = 0
    n_groups: int = 1


class Artifact(BaseModel):
    nonce: int
    vector_b64: str


class Validation(BaseModel):
    artifacts: list[Artifact]


class StatTest(BaseModel):
    dist_threshold: float | None = None  # the value of the model, see poc_models.py
    p_mismatch: float = 0.25
    fraud_threshold: float = 0.01


class PoCGenerate(PoCBase):
    nonces: list[int]
    wait: bool = False
    validation: Validation | None = None
    stat_test: StatTest = StatTest()


async def call_worker(app):
    """A running generation finds the PoC work itself. This call is for an engine that is free."""
    out = await app.state.engine_client.collective_rpc(method="gv_poc_work", timeout=24 * 3600)
    while isinstance(out, (list, tuple)):
        out = out[0]
    if out.get("error"):
        raise RuntimeError(out["error"])


async def do(app, what: str, **body) -> dict:
    """One task of the worker: `generate` or `validate`, see poc.py."""
    name = f"{time.time_ns()}-{uuid.uuid4().hex}"
    poc_queue.write(f"{name}.task", dict(body, do=what))
    call = asyncio.create_task(call_worker(app))
    while (out := poc_queue.take(f"{name}.done")) is None:
        if call.done():
            call.result()
        await asyncio.sleep(0.02)
    if "error" in out:
        raise HTTPException(status_code=500, detail=out["error"])
    return out


async def post(url: str, payload: dict):
    async with httpx.AsyncClient(timeout=30) as client:
        for i in range(5):
            try:
                if (await client.post(url, json=payload)).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(min(2**i, 10))


def meta(body: PoCBase) -> dict:
    return body.model_dump(include={"block_hash", "block_height", "public_key", "node_id"})


def background(coro):
    task = asyncio.create_task(coro)
    jobs.add(task)
    task.add_done_callback(jobs.discard)


async def mine(app, cfg: PoCInit):
    """The worker makes nonces while the order exists. This loop only sends them."""
    for name in poc_queue.names(".nonces"):  # of the last order
        poc_queue.take(name)
    start, step = cfg.node_id + cfg.group_id * cfg.node_count, cfg.n_groups * cfg.node_count
    order = dict(block_hash=cfg.block_hash, public_key=cfg.public_key, start=start, step=step)
    poc_queue.write(poc_queue.ORDER, order)
    background(call_worker(app))
    while True:
        for name in poc_queue.names(".nonces"):
            out = poc_queue.take(name)
            mining["total"] += len(out["artifacts"])
            if cfg.url:
                background(post(f"{cfg.url}/generated", dict(meta(cfg), **out)))
        await asyncio.sleep(0.05)


def active() -> bool:
    return mining["task"] is not None and not mining["task"].done()


@router.post("/init/generate")
async def init(body: PoCInit, raw: Request) -> dict:
    if active():
        raise HTTPException(status_code=409, detail="Already generating")
    mining.update(config=body, start=time.time(), total=0, task=asyncio.create_task(mine(raw.app, body)))
    return {"status": "OK", "pow_status": {"status": "GENERATING"}}


@router.post("/stop")
async def stop() -> dict:
    if active():
        mining["task"].cancel()
        await asyncio.gather(mining["task"], return_exceptions=True)
        poc_queue.take(poc_queue.ORDER)
    return {"status": "OK", "pow_status": {"status": "STOPPED"}}


@router.get("/status")
async def status() -> dict:
    if not active():
        return {"status": "IDLE", "config": None, "stats": None}
    cfg, total, seconds = mining["config"], mining["total"], time.time() - mining["start"]
    config = dict(meta(cfg), node_count=cfg.node_count, group_id=cfg.group_id, n_groups=cfg.n_groups)
    return {
        "status": "GENERATING",
        "config": config,
        "stats": {"total_processed": total, "nonces_per_second": total / max(seconds, 1e-9)},
    }


@router.get("/versions")
async def versions() -> dict:
    """A generation waits for the PoC work, so a node can validate PoC while it serves."""
    return {"vllm_version": importlib.metadata.version("vllm"), "poc_validation_inference": True}


async def work(app, body: PoCGenerate) -> dict:
    what = dict(block_hash=body.block_hash, public_key=body.public_key)
    if body.validation is None:
        return await do(app, "generate", nonces=body.nonces, **what)
    return await do(app, "validate", **body.validation.model_dump(), **what, **body.stat_test.model_dump())


@router.post("/generate")
async def generate(body: PoCGenerate, raw: Request) -> dict:
    if body.validation and [a.nonce for a in body.validation.artifacts] != body.nonces:
        raise HTTPException(status_code=400, detail="the nonces of the artifacts are not the nonces of the request")
    request_id = str(uuid.uuid4())
    if body.wait:
        return dict(status="completed", request_id=request_id, **await work(raw.app, body))

    async def job():
        try:
            out = await work(raw.app, body)
            results[request_id] = dict(status="completed", request_id=request_id, **out)
        except Exception as e:
            results[request_id] = dict(status="failed", request_id=request_id, error=str(e))
            return
        if body.url:
            kind = "validated" if body.validation else "generated"
            await post(f"{body.url}/{kind}", dict(meta(body), request_id=request_id, **out))

    results[request_id] = dict(status="queued", request_id=request_id)
    background(job())
    return {"status": "queued", "request_id": request_id, "queued_count": len(body.nonces)}


@router.get("/generate/{request_id}")
async def result(request_id: str) -> dict:
    if request_id not in results:
        raise HTTPException(status_code=404, detail=f"Request {request_id} not found")
    return results[request_id]
