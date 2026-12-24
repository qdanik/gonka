"""python -m gonka_video.serve --model M --port P --host H [vLLM-Omni options]

Starts vLLM-Omni with the routes and the worker extension of the video node. It takes the command line that MLNode
builds for its model process, so MLNode can run it through MLNODE_VLLM_MODULE.
"""

import argparse
import os
import sys


def main():
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--model", required=True)
    for name in ("--dtype", "--worker-extension-cls", "--scheduling-policy"):  # MLNode sets them for LLM engines
        ap.add_argument(name)
    known, rest = ap.parse_known_args()
    os.environ["GONKA_VIDEO_SECRET"] = os.urandom(16).hex()  # the worker process gets the same value
    os.environ["GONKA_VIDEO_MODEL"] = known.model

    from vllm_omni.entrypoints.openai import api_server

    from . import poc_routes, routes

    api_server.router.include_router(routes.router)
    api_server.router.include_router(poc_routes.router)

    extension = "gonka_video.worker.VideoWorkerExtension"
    sys.argv = ["vllm", "serve", known.model, "--omni", "--worker-extension-cls", extension, *rest]
    from vllm.entrypoints.cli.main import main as vllm_main

    vllm_main()


if __name__ == "__main__":
    main()
