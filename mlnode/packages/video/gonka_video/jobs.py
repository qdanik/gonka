"""The jobs of this engine: a generation, or the model part of a check."""

import asyncio
import contextlib
import json
import logging
import os
import time

from fastapi import Request
from vllm_omni.entrypoints.openai.video.generation.helpers import (
    Omnivideo,
    VideoGenerationRequest,
    _resolve_video_runtime_context,
)

from . import store
from .record import Generation
from .worker import ORDER


async def _run(app, item: str, job: dict) -> bytes:
    """The usual generation of the engine, with an order for the worker. Returns the MP4."""
    raw, request = Request({"type": "http", "app": app}), VideoGenerationRequest(**job["request"])
    handler = Omnivideo(raw)
    handler.set_stage_configs_if_missing(_resolve_video_runtime_context(raw)[1])
    order = dict(job, id=item, key=os.environ["GONKA_VIDEO_SECRET"])
    request.extra_params = {**(request.extra_params or {}), ORDER: order}
    return bytes((await handler.generate_video_bytes(request, f"gonka-{item}"))[0])


async def _pulse(item: str):
    """Shows that the engine is alive, see store.state()."""
    with contextlib.suppress(FileNotFoundError):  # the item was deleted
        while True:
            os.utime(store.path(item, "engine"))
            await asyncio.sleep(5)


async def _do(app, item: str):
    pulse, t0 = asyncio.create_task(_pulse(item)), time.time()
    try:
        store.write(item, "video.mp4", await _run(app, item, json.loads(store.read(item, "job.json"))))
        root = (await asyncio.to_thread(Generation, item)).root
        result = dict(status="completed", commitment=dict(id=item, root=root))
    except Exception as e:
        result = dict(status="failed", error=getattr(e, "message", "") or str(e) or type(e).__name__)
        if store.has(item, "check.json"):  # a check has no video, so the engine ends it with an error
            result = dict(status="completed")
    finally:
        pulse.cancel()
    with contextlib.suppress(FileNotFoundError):
        store.write(item, "result.json", json.dumps(dict(result, seconds=round(time.time() - t0, 3))).encode())


async def work(app):
    """Takes the next job of the node when this engine is free."""
    while True:
        try:
            item = store.take()
            await (_do(app, item) if item else asyncio.sleep(0.1))
        except Exception:  # for example a full disk
            logging.exception("the queue of video jobs")
            await asyncio.sleep(1)


async def done(item: str) -> dict:
    """Waits for the end of a job."""
    while (now := store.state(item))["status"] not in ("completed", "failed"):
        await asyncio.sleep(0.05)
    return now
