"""test-mlnode.py MLNODE_URL OUT.json: the MLNode image with the video engine, through the API of MLNode.

MLNode starts the model process, proxies /v1/* to it and fans its PoC routes out to it.

  1. MLNode loads the model (POST /api/v1/inference/up);
  2. inference with a commitment, then the delivered MP4;
  3. validation of that generation;
  4. requests that must fail: another prompt, another seed, a changed commitment;
  5. PoC through the routes of MLNode with a callback receiver, and replays;
  6. MLNode stops the model.

Environment: MODEL (path of the model in the container), ENGINE_ARGS (JSON list of engine options),
REQUEST (the form of /v1/videos/sync as JSON), POC_SECONDS, HOOK_PORT, VIDEO_OUT (file for the MP4)."""
import http.server
import json
import os
import sys
import threading
import time

import httpx

M, OUT = sys.argv[1], sys.argv[2]
env = os.environ.get
MODEL = env("MODEL") or sys.exit("set MODEL to the path of the model in the container")
HOOK = f"http://127.0.0.1:{env('HOOK_PORT', '9011')}"
form = {k: v if isinstance(v, str) else json.dumps(v) for k, v in json.loads(env("REQUEST")).items()}
OTHER = env("OTHER_PROMPT", "Aerial shot of waves breaking on a black sand beach, slow motion")
report = {}
c = httpx.Client(timeout=7200)


def show(name, value):
    report[name] = value
    print(f"{name}: {json.dumps(value)[:600]}", flush=True)
    json.dump(report, open(OUT, "w"), indent=1)


def stat(xs):
    xs = sorted(xs)
    return dict(n=len(xs), median=xs[len(xs) // 2], max=xs[-1])


def post(path, body):
    r = c.post(f"{M}{path}", json=body)
    return r.json() if r.status_code == 200 else dict(http=r.status_code, detail=r.text[:300])


def check(request, commitment, **kw):
    t0 = time.time()
    out = post("/v1/videos/validation", dict(request=request, commitment=commitment, executor_url=M, **kw))
    return dict(out, seconds=round(time.time() - t0, 1))


# ---- 1. MLNode loads the model
show("state_before", c.get(f"{M}/api/v1/state").json())
t0 = time.time()
r = c.post(f"{M}/api/v1/inference/up", json=dict(
    model=MODEL, dtype="auto", additional_args=json.loads(env("ENGINE_ARGS", '["--max-num-seqs", "1"]'))))
show("inference_up", dict(http=r.status_code, body=r.json(), seconds=round(time.time() - t0, 1)))
if r.status_code != 200:
    sys.exit("MLNode did not load the model")
for _ in range(120):                     # MLNode marks the backend healthy on its own probe cycle
    state = c.get(f"{M}/api/v1/state").json()
    if state.get("inference_healthy"):
        break
    time.sleep(2)
show("state_after_up", state)
show("versions", c.get(f"{M}/api/v1/versions").json())

# ---- 2. inference through the proxy of MLNode
t0 = time.time()
r = c.post(f"{M}/v1/videos/committed", files={k: (None, v) for k, v in form.items()})
if r.status_code != 200:
    show("inference", dict(http=r.status_code, detail=r.text[:600]))
    sys.exit("generation failed")
gen, seconds = r.json(), round(time.time() - t0, 1)
request, commitment = gen["request"], gen["commitment"]
video = c.get(f"{M}/v1/videos/committed/{gen['id']}/content").content
if env("VIDEO_OUT"):
    open(env("VIDEO_OUT"), "wb").write(video)
show("inference", dict(seconds=seconds, model=gen["model"], calls=commitment["calls"], video_bytes=len(video)))

# ---- 3. validation: the validator gets the record from the MLNode of the executor
show("validate_secret_call", check(request, commitment))
calls = commitment["calls"]
show("validate_calls", [check(request, commitment, call=k) for k in (0, calls // 2, calls - 1)])

# ---- 4. requests that must fail
show("other_prompt", check(dict(request, prompt=OTHER), commitment, call=calls // 2))
show("other_seed", check(dict(request, seed=request["seed"] + 1), commitment, call=calls // 2))
show("changed_commitment", check(request, dict(commitment, tape="00" * 32), call=0))

# ---- 5. PoC through the routes of MLNode
got = {"generated": [], "validated": []}


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        got[self.path.strip("/")].append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(200); self.end_headers(); self.wfile.write(b"{}")

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", int(HOOK.rsplit(":", 1)[1])), Hook)
threading.Thread(target=srv.serve_forever, daemon=True).start()
head = dict(block_hash="0xc0ffee", block_height=42, public_key="node-key", node_id=0, node_count=1,
            params=dict(model=MODEL, seq_len=0))
show("poc_init", post("/api/v1/inference/pow/init/generate", dict(head, url=HOOK)))
seconds = int(env("POC_SECONDS", "90"))
time.sleep(seconds)
st = c.get(f"{M}/api/v1/inference/pow/status").json()
show("poc_status", dict(status=st["status"], backends=[dict(port=b["port"], status=b["status"], stats=b.get("stats"))
                                                       for b in st["backends"]]))
show("state_while_mining", c.get(f"{M}/api/v1/state").json())
show("poc_stop", post("/api/v1/inference/pow/stop", {}))
arts = [a for p in got["generated"] for a in p["artifacts"]]
show("poc_callbacks", dict(batches=len(got["generated"]), artifacts=len(arts), per_minute=round(60 * len(arts) / seconds, 1),
                           encoding=got["generated"][0].get("encoding") if got["generated"] else None))
sample = arts[:32]
body = dict(head, nonces=[a["nonce"] for a in sample], wait=True, validation=dict(artifacts=sample),
            stat_test=dict(dist_threshold=0.04, p_mismatch=0.001, fraud_threshold=0.01))
r = post("/api/v1/inference/pow/generate", body)
show("poc_validate", dict(n_total=r["n_total"], n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"],
                          flips=stat([max(p["flips"]) for p in r["per_nonce"]])))
r = post("/api/v1/inference/pow/generate", dict(body, block_hash="0xdecaf"))
show("poc_validate_other_block", dict(n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"]))
q = post("/api/v1/inference/pow/generate", dict(body, wait=False, url=HOOK))
for _ in range(180):
    if got["validated"]:
        break
    time.sleep(1)
polled = c.get(f"{M}/api/v1/inference/pow/generate/{q['request_id']}").json()
show("poc_queued", dict(request_id=q["request_id"], callback=bool(got["validated"]), polled=polled.get("status"),
                        n_mismatch=polled.get("n_mismatch")))

# ---- 6. MLNode stops the model
show("inference_down", post("/api/v1/inference/down", {}))
time.sleep(5)
show("state_after_down", c.get(f"{M}/api/v1/state").json())
print("MLNODE-TEST-DONE", flush=True)
