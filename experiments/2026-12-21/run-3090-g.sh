#!/bin/bash
# run-3090-g.sh: four more honest FP16 videos for the per-step limits. It starts when
# run-3090-f.sh ends.
G=${GV:?set GV to the work folder (not under /dev/shm)}
export HF_HOME=$G/hf PYTHONPATH=$G/work
cd $G/work/experiments/2026-12-21-3090
while kill -0 "$(cat $G/run-f.pid)" 2>/dev/null; do sleep 20; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
$PY -u exp_tape.py --sampler unipc --dtype fp16 --tape-bits 12 --first 2 --videos 6 --cases honest \
  --out $G/results/fp16-t12 2>&1 | grep --line-buffered -v -E "$F"
echo "RUN-3090-G-DONE $(date -u +%T)"
