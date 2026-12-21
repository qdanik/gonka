#!/bin/bash
# run-h200-rerun.sh: the first BF16 video again (its first run stopped at the load of the distilled
# model). It starts when the main run ends.
G=${GV:?set GV to the work folder (not under /dev/shm)}
FR=${FR:-33}
export HF_HOME=$G/hf PYTHONPATH=$G/work GV_MODEL=$G/models/wan21-14b GV_FAST=$G/models/wan21-14b-fast
cd $G/work/experiments/2026-12-21
while kill -0 "$(cat $G/run.pid)" 2>/dev/null; do sleep 20; done
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
echo "STAGE-START bf16-v0-again $(date -u +%T)"
$PY -u exp_tape.py --sampler unipc --frames $FR --height 480 --width 832 --videos 1 --extra-bits "" --out $G/results/bf16 2>&1 | grep --line-buffered -v -E "$F"
echo "STAGE-DONE bf16-v0-again rc=${PIPESTATUS[0]} $(date -u +%T)"
while read -r name url; do [ -f "$G/$name" ] && curl -s -o /dev/null -w "upload $name %{http_code}\n" -T "$G/$name" "$url"; done < $G/urls.txt
echo "RERUN-DONE $(date -u +%T)"
while read -r name url; do [ "$name" = logs/run.log ] && curl -s -o /dev/null -T "$G/$name" "$url"; done < $G/urls.txt
