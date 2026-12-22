"""Files of one generation or one check, shared by the API process and the diffusion worker:
<GONKA_VIDEO_STORE>/<hash of the id>/{record.json, tape.json, tape.bin, video.mp4, check.json}."""
import hashlib
import json
import os
import shutil
import time

ROOT = os.environ.get("GONKA_VIDEO_STORE", "/tmp/gonka-video-store")
KEEP_HOURS = float(os.environ.get("GONKA_VIDEO_KEEP_HOURS", "72"))


def folder(item: str) -> str:
    return os.path.join(ROOT, hashlib.sha256(item.encode()).hexdigest()[:32])


def path(item: str, name: str) -> str:
    return os.path.join(folder(item), name)


def create(item: str):
    """A new folder; FileExistsError when the id is in use. Old folders are removed here."""
    os.makedirs(ROOT, exist_ok=True)
    for name in os.listdir(ROOT):
        old = os.path.join(ROOT, name)
        if time.time() - os.path.getmtime(old) > KEEP_HOURS * 3600:
            shutil.rmtree(old, ignore_errors=True)
    os.makedirs(folder(item))


def remove(item: str):
    shutil.rmtree(folder(item), ignore_errors=True)


def write(item: str, name: str, data: bytes):
    """The file appears only when it is complete."""
    target = path(item, name)
    with open(target + ".part", "wb") as f:
        f.write(data)
    os.replace(target + ".part", target)


def read(item: str, name: str) -> bytes:
    with open(path(item, name), "rb") as f:
        return f.read()


def write_json(item: str, name: str, value):
    write(item, name, json.dumps(value).encode())


def read_json(item: str, name: str):
    return json.loads(read(item, name))
