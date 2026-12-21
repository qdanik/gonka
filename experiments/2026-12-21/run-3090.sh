#!/bin/bash
# run-3090.sh: all experiments of 21 December on the 3090 node, one after another.
G=${GV:?set GV to the work folder (not under /dev/shm)}
export HF_HOME=$G/hf PYTHONPATH=$G/work
cd $G/work/experiments/2026-12-21-3090
until grep -q "SETUP-DONE" $G/logs/setup.log; do sleep 10; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
for i in 1 2; do $PY -u exp_det.py 2>&1 | grep -E "^DET|Traceback|Error"; done
echo "DET-DONE $(date -u +%T)"
for s in unipc euler; do
  $PY -u exp_tape.py --sampler $s --out $G/results/small 2>&1 | grep --line-buffered -v -E "$F"
  echo "TAPE-$s-DONE $(date -u +%T)"
done
$PY -u exp_precision.py --out $G/results/small 2>&1 | grep --line-buffered -v -E "$F"
echo "RUN-3090-DONE $(date -u +%T)"
