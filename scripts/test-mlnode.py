"""test-mlnode.py MLNODE_URL OUT.json: the MLNode image with the video engine, through the API of MLNode.

MLNode starts the model process, proxies /v1/* to it and fans its PoC routes out to it.

  1. MLNode loads the model (POST /api/v1/inference/up);
  2. inference with a commitment, then the delivered MP4;
  3. validation of that generation (single steps, the secret step, the delivered video);
  4. requests that must fail: a wrong commitment, another prompt, the same record under another seed;
  5. PoC through the routes of MLNode with a callback receiver, and replays;
  6. MLNode stops the model.

Environment: MODEL (path of the model in the container), ENGINE_ARGS (JSON list of engine options),
FRAMES, HEIGHT, WIDTH, STEPS, GUIDANCE, GUIDANCE_2, SHIFT, FPS, POC_SECONDS, HOOK_PORT, VIDEO_OUT
(file for the MP4)."""
import http.server
import json
import os
import sys
import threading
import time

import httpx

M, OUT = sys.argv[1], sys.argv[2]
PROMPT = "A red fox running through deep snow in a pine forest, golden hour, cinematic"
OTHER = "Aerial shot of waves breaking on a black sand beach, slow motion"
NEG = "blurry, low quality, static, distorted, watermark, text"
env = os.environ.get
MODEL = env("MODEL") or sys.exit("set MODEL to the path of the model in the container")
HOOK = f"http://127.0.0.1:{env('HOOK_PORT', '9011')}"
params = dict(frames=int(env("FRAMES", "33")), height=int(env("HEIGHT", "480")), width=int(env("WIDTH", "832")),
              steps=int(env("STEPS", "50")), guidance=float(env("GUIDANCE", "5.0")), shift=float(env("SHIFT", "3.0")),
              fps=int(env("FPS", "16")))
if env("GUIDANCE_2"):
    params["guidance_2"] = float(env("GUIDANCE_2"))
report = {}
c = httpx.Client(timeout=3600)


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


def step(request, commitment, **kw):
    return post("/v1/videos/validation/step", dict(request=request, commitment=commitment, executor_url=M, **kw))


def brief(r):
    keys = ("k", "valid", "flips", "eps", "score", "noise_coef", "psnr_min", "psnr_mean", "reason", "http", "detail")
    return {k: (round(r[k], 4) if isinstance(r.get(k), float) else r.get(k)) for k in keys if k in r}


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
gen = post("/v1/videos/committed", dict(prompt=PROMPT, negative_prompt=NEG, seed=0, request_id=f"mlnode-{int(t0)}", **params))
if "commitment" not in gen:
    show("inference", gen)
    sys.exit("generation failed")
request, commitment, rid = gen["request"], gen["commitment"], gen["id"]
video = c.get(f"{M}/v1/videos/committed/{rid}/content").content
if env("VIDEO_OUT"):
    open(env("VIDEO_OUT"), "wb").write(video)
show("inference", dict(seconds=round(time.time() - t0, 1), parts=gen["seconds"], video_bytes=len(video),
                       leaves=commitment["leaves"], shape=commitment["shape"]))

# ---- 3. validation through MLNode: the validator fetches the latents from the MLNode of the executor
n = request["steps"]
ks = sorted({0, 1, n // 4, n // 2, 3 * n // 4, n - 2, n - 1})
show("validate_steps", [brief(step(request, commitment, step=k)) for k in ks])
show("validate_secret_step", brief(step(request, commitment)))
show("validate_end", brief(post("/v1/videos/validation/end", dict(request=request, commitment=commitment, executor_url=M))))

# ---- 4. requests that must fail
show("wrong_commitment", brief(step(request, dict(commitment, root="00" * 32), step=min(5, n - 1))))
show("wrong_prompt", brief(step(dict(request, prompt=OTHER), commitment, step=n // 2)))
show("record_under_another_seed", [brief(step(dict(request, seed=1), commitment, step=k)) for k in (0, n // 2, n - 1)])
show("end_under_another_seed", brief(post("/v1/videos/validation/end", dict(
    request=dict(request, seed=1), commitment=commitment, executor_url=M))))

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
