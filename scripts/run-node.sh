#!/bin/bash
# run-node.sh MODEL_DIR [engine options]: start the video engine the way MLNode starts its model
# process (same arguments, including the ones MLNode adds for LLM engines) and wait for /health.
#   GV=/root/gv PORT=5001 bash run-node.sh /root/gv/models/wan22-t2v-a14b --max-num-seqs 1
# GV must be on a disk or on a tmpfs of its own, not under /dev/shm. WAIT is the time limit in seconds.
G=${GV:?set GV to the work folder}
case "$(readlink -m "$G")" in /dev/shm*) echo "RUN-REFUSED: $G is under /dev/shm"; exit 1;; esac
MODEL=${1:?model folder}; shift
PORT=${PORT:-5001}
mkdir -p $G/logs $G/store
export HF_HOME=$G/hf PYTHONPATH=$G/work
export GONKA_VIDEO_STORE=$G/store
cd $G
nohup setsid $G/venv/bin/python -m gonka_video.serve --model "$MODEL" --dtype auto --port $PORT --host 0.0.0.0 \
  --worker-extension-cls gonka_poc.worker.PoCWorkerExtension --scheduling-policy priority "$@" \
  > $G/logs/node.log 2>&1 < /dev/null &
echo $! > $G/node.pid
END=$((SECONDS + ${WAIT:-1800}))
while [ $SECONDS -lt $END ]; do
  curl -s -m 3 -o /dev/null -f localhost:$PORT/health && { echo "NODE-UP $(date -u +%T)"; exit 0; }
  kill -0 "$(cat $G/node.pid)" 2>/dev/null || break
  sleep 3
done
kill -0 "$(cat $G/node.pid)" 2>/dev/null && { echo "NODE-STARTS $(date -u +%T)"; exit 2; }
echo "NODE-FAILED $(date -u +%T)"; grep -E "Error|error:|Traceback|unrecognized|CUDA out of memory" $G/logs/node.log | tail -15 | cut -c1-300
exit 1
