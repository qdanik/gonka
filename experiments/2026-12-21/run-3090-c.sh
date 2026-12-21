#!/bin/bash
# run-3090-c.sh: third set of experiments. It starts when run-3090-b.sh ends.
G=${GV:?set GV to the work folder (not under /dev/shm)}
export HF_HOME=$G/hf PYTHONPATH=$G/work
cd $G/work/experiments/2026-12-21-3090
while kill -0 "$(cat $G/run-b.pid)" 2>/dev/null; do sleep 20; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
$PY -u exp_precision.py --out $G/results/small 2>&1 | grep --line-buffered -v -E "$F"
echo "PRECISION-DONE $(date -u +%T)"
$PY -u exp_tape.py --sampler euler --videos 2 --out $G/results/small 2>&1 | grep --line-buffered -v -E "$F"
echo "RUN-3090-C-DONE $(date -u +%T)"
