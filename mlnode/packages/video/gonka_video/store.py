"""Files of the generations and the checks, and the queue of the node. All engines of a node share them."""

import contextlib
import hashlib
import json
import os
import shutil
import time
from glob import glob

ROOT = os.environ.get("GONKA_VIDEO_STORE", "/tmp/gonka-video-store")
KEEP_HOURS = float(os.environ.get("GONKA_VIDEO_KEEP_HOURS", "24"))
KEEP_STATES_HOURS = float(os.environ.get("GONKA_VIDEO_KEEP_STATES_HOURS", "2"))  # the latents of all steps are large
SILENT = 60  # seconds without a sign from an engine


def path(item: str, name: str = "") -> str:
    return os.path.join(ROOT, "items", hashlib.sha256(item.encode()).hexdigest()[:32], name)


def _queue() -> str:
    """The waiting jobs for the model of this engine. The name of a file gives the order and the item."""
    model = os.environ.get("GONKA_VIDEO_MODEL", "").encode()
    return os.path.join(ROOT, "queue", hashlib.sha256(model).hexdigest()[:8])


def write(item: str, name: str, data: bytes):
    """The file appears only when it is complete."""
    with open(path(item, name + ".part"), "wb") as f:
        f.write(data)
    os.replace(path(item, name + ".part"), path(item, name))


def read(item: str, name: str) -> bytes:
    with open(path(item, name), "rb") as f:
        return f.read()


def has(item: str, name: str) -> bool:
    return os.path.exists(path(item, name))


def create(item: str, job: dict):
    sweep()
    os.makedirs(path(item))
    write(item, "job.json", json.dumps(dict(job, created_at=int(time.time()))).encode())


def remove(item: str):
    shutil.rmtree(path(item), ignore_errors=True)


def put(item: str, first: bool = False):
    """Puts an item in the queue, before all others with `first`."""
    os.makedirs(_queue(), exist_ok=True)
    open(os.path.join(_queue(), f"{0 if first else 1}-{time.time_ns()}-{item}"), "x").close()


def take() -> str | None:
    """The next item of the queue. Only one engine gets it."""
    for name in sorted(os.listdir(_queue())) if os.path.isdir(_queue()) else []:
        with contextlib.suppress(FileNotFoundError):  # another engine was faster, or the item was deleted
            os.remove(os.path.join(_queue(), name))
            item = name.split("-")[-1]
            write(item, "engine", b"")
            return item
    return None


def state(item: str) -> dict | None:
    """What a client sees of a job. None: no such item."""
    try:
        job = json.loads(read(item, "job.json"))
        out = dict(id=item, status="queued", created_at=job["created_at"], request=job["request"])
        if has(item, "result.json"):
            return dict(out, **json.loads(read(item, "result.json")))
        if has(item, "engine"):
            if time.time() - os.path.getmtime(path(item, "engine")) > SILENT:
                return dict(out, status="failed", error="the engine stopped")
            step, steps = map(int, read(item, "progress").split()) if has(item, "progress") else (0, 1)
            return dict(out, status="in_progress", step=step, steps=steps, progress=100 * max(step - 1, 0) // steps)
        return out
    except FileNotFoundError:
        return None


def keep_state(item: str, k: int):
    """Deletes the states of all other rounds."""
    for name in os.listdir(path(item)):
        if name.startswith("state-") and name != f"state-{k}.bin":
            os.remove(path(item, name))


def sweep():
    """Deletes old items, and the old states of the other ones."""
    now = time.time()
    for folder in glob(os.path.join(ROOT, "items", "*")):
        with contextlib.suppress(FileNotFoundError):  # another engine can delete at the same time
            if now - os.path.getmtime(os.path.join(folder, "job.json")) > KEEP_HOURS * 3600:
                shutil.rmtree(folder)
                continue
            for name in glob(os.path.join(folder, "state-*")):
                if now - os.path.getmtime(name) > KEEP_STATES_HOURS * 3600:
                    os.remove(name)
    for folder in glob(os.path.join(ROOT, "poc", "*")):  # of engines that do not run any more
        if now - os.path.getmtime(folder) > KEEP_HOURS * 3600:
            shutil.rmtree(folder, ignore_errors=True)
