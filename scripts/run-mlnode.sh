#!/bin/bash
# run-mlnode.sh IMAGE MODELS_DIR MODEL OUT.json: start the video MLNode image and run test-mlnode.py
# against it. Only MODELS_DIR is mounted (read-only, at /models); MODEL is a folder name in it.
# The request parameters and ENGINE_ARGS come from the environment (see test-mlnode.py).
# DOCKER_ENV holds more "-e NAME=value" options for the container. PYTHON is the interpreter of the
# test client (it needs httpx); the default is $GV/venv/bin/python.
#   GV=/root/gv bash run-mlnode.sh ghcr.io/gonka-ai/mlnode:4.1.0-cu12-video-rc2 /root/gv/models wan22-t2v-a14b out.json
G=${GV:?set GV to the work folder}
IMG=${1:?image}; MODELS=${2:?models folder}; NAME=${3:?model folder name}; OUT=${4:?report file}
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p $G/logs
docker rm -f mlnode-video > /dev/null 2>&1
docker run -d --name mlnode-video --gpus all --network host --shm-size 16g -v "$MODELS":/models:ro \
  -e GONKA_VIDEO_SECRET=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n') $DOCKER_ENV \
  "$IMG" python -m uvicorn api.app:app --host 0.0.0.0 --port 8080 > /dev/null || { echo "MLNODE-FAILED docker run"; exit 1; }
for i in $(seq 1 60); do curl -s -m 3 -o /dev/null localhost:8080/api/v1/state && break; sleep 3; done
if curl -s -m 3 -o /dev/null localhost:8080/api/v1/state; then
  echo "MLNODE-UP $(date -u +%T)"
  MODEL=/models/$NAME ${PYTHON:-$G/venv/bin/python} -u $HERE/test-mlnode.py http://127.0.0.1:8080 "$OUT"
  echo "MLNODE-TEST-EXIT $?"
else
  echo "MLNODE-FAILED"; docker logs --tail 30 mlnode-video 2>&1 | cut -c1-240
fi
docker logs mlnode-video > $G/logs/mlnode-container.log 2>&1
nvidia-smi --query-gpu=memory.used --format=csv,noheader
echo "MLNODE-TEST-END $(date -u +%T)"
