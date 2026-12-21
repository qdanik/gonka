#!/bin/bash
# run-h200.sh: the experiments on the full model (Wan 2.1 14B, 480x832) on one H200.
#   GV=/home/ubuntu/gv FR=33 bash run-h200.sh
# Stages run one after another. A failed stage does not stop the next one. After each stage the
# result files go to S3 through the presigned links in $GV/urls.txt ("name url" per line).
G=${GV:?set GV to the work folder (not under /dev/shm)}
FR=${FR:-33}
export HF_HOME=$G/hf PYTHONPATH=$G/work GV_MODEL=$G/models/wan21-14b GV_FAST=$G/models/wan21-14b-fast
cd $G/work/experiments/2026-12-21
PY=$G/venv/bin/python
F='it/s\]|Loading|Warning|deprecate\(|warn'
SIZE="--frames $FR --height 480 --width 832"
R=$G/results

upload() {
  [ -f $G/urls.txt ] || return 0
  while read -r name url; do
    [ -f "$G/$name" ] && curl -s -o /dev/null -w "upload $name %{http_code}\n" -T "$G/$name" "$url"
  done < $G/urls.txt
}

stage() {
  local name=$1; shift
  echo "STAGE-START $name $(date -u +%T)"
  "$@" 2>&1 | grep --line-buffered -v -E "$F"
  echo "STAGE-DONE $name rc=${PIPESTATUS[0]} $(date -u +%T)"
  upload
}

ALL=honest,model:fp8,model:int8,model:skip17,model:distill,short_2,short_5,fab_distill3
[ -n "${SKIP_PRECISION:-}" ] || stage precision $PY -u exp_precision.py $SIZE --cpu-steps 0 --out $R/prec
upload
stage bf16-v0     $PY -u exp_tape.py --sampler unipc $SIZE --videos 1 --extra-bits "" --out $R/bf16
stage bind        $PY -u exp_bind.py $SIZE --videos 2 --out $R/bind
stage bf16-v1     $PY -u exp_tape.py --sampler unipc $SIZE --first 1 --videos 2 --extra-bits "" --out $R/bf16
stage bf16-honest $PY -u exp_tape.py --sampler unipc $SIZE --first 2 --videos 6 --cases honest --extra-bits "" --out $R/bf16
if [ -n "${FP16:-}" ]; then      # the serving precision is BF16; FP16 is measured only on request
  stage fp16-v0     $PY -u exp_tape.py --sampler unipc $SIZE --dtype fp16 --tape-bits 12 --videos 1 --cases $ALL --out $R/fp16
  stage fp16-v1     $PY -u exp_tape.py --sampler unipc $SIZE --dtype fp16 --tape-bits 12 --first 1 --videos 2 --cases $ALL --out $R/fp16
  stage fp16-honest $PY -u exp_tape.py --sampler unipc $SIZE --dtype fp16 --tape-bits 12 --first 2 --videos 6 --cases honest --out $R/fp16
fi
stage det         bash -c "$PY -u exp_det.py $FR 480 832; $PY -u exp_det.py $FR 480 832"
$PY summarize_bind.py $R/bind
echo "RUN-H200-DONE $(date -u +%T)"
upload
