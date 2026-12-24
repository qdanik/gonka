"""The PoC work of one engine, as files. The worker does it also between two model calls of a generation, so a long
video does not stop the PoC."""

import json
import os

from . import poc, store

ORDER = "mine"  # exists while the node must make nonces


def _path(name: str = "") -> str:
    """Each engine has its own folder, because MLNode gives other nonces to each engine."""
    return os.path.join(store.ROOT, "poc", os.environ["GONKA_VIDEO_SECRET"], name)


def names(ending: str = "") -> list:
    return sorted(n for n in os.listdir(_path()) if n.endswith(ending)) if os.path.isdir(_path()) else []


def write(name: str, value: dict):
    os.makedirs(_path(), exist_ok=True)
    with open(_path(name) + ".part", "w") as f:
        json.dump(value, f)
    os.replace(_path(name) + ".part", _path(name))


def take(name: str) -> dict | None:
    """The contents of a file, which is then deleted."""
    if not os.path.exists(_path(name)):
        return None
    with open(_path(name)) as f:
        value = json.load(f)
    os.remove(_path(name))
    return value


def work(model):
    """The worker: does all tasks, and makes nonces until the order is gone."""
    last, count = None, 0
    while True:
        if tasks := names(".task"):
            body = take(tasks[0])
            try:
                out = getattr(poc, body.pop("do"))(model, **body)
            except Exception as e:
                out = dict(error=f"{type(e).__name__}: {e}")
            write(tasks[0].replace(".task", ".done"), out)
        elif os.path.exists(_path(ORDER)):
            with open(_path(ORDER)) as f:
                order = json.load(f)
            if order != last:
                last, count = order, 0
            nonces = [order["start"] + order["step"] * (count + i) for i in range(model.poc_batch)]
            write(f"{count:012d}.nonces", poc.generate(model, order["block_hash"], order["public_key"], nonces))
            count += model.poc_batch
        else:
            return
