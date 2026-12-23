"""Files of one generation or one check, shared by the API process and the diffusion worker."""

import hashlib
import os
import shutil
import time

ROOT = os.environ.get("GONKA_VIDEO_STORE", "/tmp/gonka-video-store")
KEEP_HOURS = float(os.environ.get("GONKA_VIDEO_KEEP_HOURS", "3"))


def path(item: str, name: str = "") -> str:
    return os.path.join(ROOT, hashlib.sha256(item.encode()).hexdigest()[:32], name)


def create(item: str):
    """A new folder. Old folders are removed here."""
    os.makedirs(ROOT, exist_ok=True)
    for name in os.listdir(ROOT):
        old = os.path.join(ROOT, name)
        if time.time() - os.path.getmtime(old) > KEEP_HOURS * 3600:
            shutil.rmtree(old, ignore_errors=True)
    os.makedirs(path(item))


def remove(item: str):
    shutil.rmtree(path(item), ignore_errors=True)


def write(item: str, name: str, data: bytes):
    with open(path(item, name), "wb") as f:
        f.write(data)


def read(item: str, name: str) -> bytes:
    with open(path(item, name), "rb") as f:
        return f.read()


def has(item: str, name: str) -> bool:
    return os.path.exists(path(item, name))


def keep_state(item: str, k: int):
    """Deletes the states of all other rounds."""
    for name in os.listdir(path(item)):
        if name.startswith("state-") and name != f"state-{k}.bin":
            os.remove(path(item, name))
