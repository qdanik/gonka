#!/bin/bash
# run-3090-e.sh: the dishonest executors again, with the transformer in FP16. It starts when
# run-3090-d.sh ends.
G=${GV:?set GV to the work folder (not under /dev/shm)}
export HF_HOME=$G/hf PYTHONPATH=$G/work
cd $G/work/experiments/2026-12-21-3090
while kill -0 "$(cat $G/run-d.pid)" 2>/dev/null; do sleep 20; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
$PY -u exp_tape.py --sampler unipc --dtype fp16 --videos 2 --cases honest,model:fp8,model:int8,model:skip17,short_2 \
  --out $G/results/fp16 2>&1 | grep --line-buffered -v -E "$F"
echo "RUN-3090-E-DONE $(date -u +%T)"
