#!/bin/bash
# setup-node.sh: environment and model weights for the experiments on one GPU node.
#   GV=/home/ubuntu/gv MODEL_REPO=Wan-AI/Wan2.1-T2V-14B-Diffusers MODEL_NAME=wan21-14b bash setup-node.sh
# GV must be on a disk or on a tmpfs of its own. A folder under /dev/shm disappears when the last
# session of the user ends.
set -x
G=${GV:?set GV to the work folder}
case "$(readlink -m "$G")" in /dev/shm*) echo "SETUP-REFUSED: $G is under /dev/shm"; exit 1;; esac
mkdir -p $G/{bin,models,logs,results,work,cache}
findmnt -n -o SOURCE,FSTYPE,AVAIL -T $G
export UV_INSTALL_DIR=$G/bin UV_NO_MODIFY_PATH=1
[ -x $G/bin/uv ] || curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH=$G/bin:$PATH UV_CACHE_DIR=$G/cache/uv UV_PYTHON_INSTALL_DIR=$G/python HF_HOME=$G/hf UV_HTTP_TIMEOUT=600
uv venv $G/venv --python 3.12 -q
export VIRTUAL_ENV=$G/venv
uv pip install -q torch==2.16.0 --torch-backend=auto
uv pip install -q diffusers==0.43.0 transformers==5.27.1 accelerate safetensors numpy scipy ftfy sentencepiece protobuf "huggingface_hub[cli]" imageio imageio-ffmpeg pytest httpx zstandard
$G/venv/bin/python -c 'import torch, diffusers, transformers; assert torch.cuda.is_available(); print("env:", torch.__version__, torch.version.cuda, diffusers.__version__, transformers.__version__, torch.cuda.get_device_name(0))'
$G/venv/bin/hf download ${MODEL_REPO:?} --local-dir $G/models/${MODEL_NAME:?} > $G/logs/dl-model.log 2>&1 && echo "DL-OK $MODEL_NAME"
[ -n "${FAST_REPO:-}" ] && $G/venv/bin/hf download $FAST_REPO --include "transformer/*" --local-dir $G/models/$MODEL_NAME-fast > $G/logs/dl-fast.log 2>&1 && echo "DL-OK $MODEL_NAME-fast"
du -sh $G/models/* $G/venv; df -h $G | tail -1
echo "SETUP-DONE $(date -u +%T)"
