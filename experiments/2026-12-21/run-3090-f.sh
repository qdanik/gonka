#!/bin/bash
# run-3090-f.sh: FP16 again with a 12-bit tape. It starts when run-3090-e.sh ends.
G=${GV:?set GV to the work folder (not under /dev/shm)}
export HF_HOME=$G/hf PYTHONPATH=$G/work
cd $G/work/experiments/2026-12-21-3090
while kill -0 "$(cat $G/run-e.pid)" 2>/dev/null; do sleep 20; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
$PY -u exp_tape.py --sampler unipc --dtype fp16 --tape-bits 12 --videos 2 --cases honest,model:fp8,model:int8,model:skip17,short_2 \
  --out $G/results/fp16-t12 2>&1 | grep --line-buffered -v -E "$F"
echo "RUN-3090-F-DONE $(date -u +%T)"
