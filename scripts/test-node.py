"""test-node.py BASE_URL OUT.json: drive a running video node (vLLM-Omni + gonka_video) over HTTP.

  1. inference with a commitment;
  2. the node validates its own generation (single steps, the secret step, the delivered video);
  3. requests that must fail: a wrong commitment, another prompt, the same record under another seed;
  4. PoC through the node's routes with a callback receiver, and replays.

The request parameters come from the environment (FRAMES, HEIGHT, WIDTH, STEPS, GUIDANCE,
GUIDANCE_2, SHIFT, FPS), so that one script serves every model."""
import http.server
import json
import os
import sys
import threading
import time

import httpx

BASE, OUT = sys.argv[1], sys.argv[2]
PROMPT = "A red fox running through deep snow in a pine forest, golden hour, cinematic"
OTHER = "Aerial shot of waves breaking on a black sand beach, slow motion"
NEG = "blurry, low quality, static, distorted, watermark, text"
env = os.environ.get
params = dict(frames=int(env("FRAMES", "33")), height=int(env("HEIGHT", "480")), width=int(env("WIDTH", "832")),
              steps=int(env("STEPS", "50")), guidance=float(env("GUIDANCE", "5.0")), shift=float(env("SHIFT", "3.0")),
              fps=int(env("FPS", "16")))
if env("GUIDANCE_2"):
    params["guidance_2"] = float(env("GUIDANCE_2"))
report = {}
http_ = httpx.Client(timeout=3600)


def show(name, value):
    report[name] = value
    print(f"{name}: {json.dumps(value)[:600]}", flush=True)
    json.dump(report, open(OUT, "w"), indent=1)


def stat(xs):
    xs = sorted(xs)
    return dict(n=len(xs), median=xs[len(xs) // 2], max=xs[-1])


def step(request, commitment, **kw):
    r = http_.post(f"{BASE}/v1/videos/validation/step",
                   json=dict(request=request, commitment=commitment, executor_url=BASE, **kw))
    return r.json() if r.status_code == 200 else dict(http=r.status_code, detail=r.text[:300])


def brief(r):
    keys = ("k", "valid", "flips", "eps", "score", "noise_coef", "reason", "http", "detail")
    return {k: (round(r[k], 4) if isinstance(r.get(k), float) else r.get(k)) for k in keys if k in r}


# ---- 1. inference with a commitment
t0 = time.time()
gen = http_.post(f"{BASE}/v1/videos/committed", json=dict(
    prompt=PROMPT, negative_prompt=NEG, seed=0, request_id=f"test-{int(t0)}", **params)).json()
request, commitment, rid = gen["request"], gen["commitment"], gen["id"]
video = http_.get(f"{BASE}/v1/videos/committed/{rid}/content").content
show("inference", dict(seconds=round(time.time() - t0, 1), parts=gen["seconds"], video_bytes=len(video),
                       leaves=commitment["leaves"], shape=commitment["shape"]))

# ---- 2. the node validates its own generation
n = request["steps"]
ks = sorted({0, 1, n // 8, n // 4, n // 2, 3 * n // 4, 7 * n // 8, n - 2, n - 1})
show("self_step", [brief(step(request, commitment, step=k)) for k in ks])
show("self_secret_step", brief(step(request, commitment)))
show("self_end", http_.post(f"{BASE}/v1/videos/validation/end",
                            json=dict(request=request, commitment=commitment, executor_url=BASE)).json())

# ---- 3. requests that must fail
show("wrong_commitment", brief(step(request, dict(commitment, root="00" * 32), step=5)))
show("wrong_prompt", brief(step(dict(request, prompt=OTHER), commitment, step=n // 2)))
show("record_under_another_seed", [brief(step(dict(request, seed=1), commitment, step=k)) for k in (0, n // 2, n - 1)])
show("end_under_another_seed", http_.post(f"{BASE}/v1/videos/validation/end", json=dict(
    request=dict(request, seed=1), commitment=commitment, executor_url=BASE)).json())

if env("SKIP_POC"):
    print("NODE-TEST-DONE (PoC skipped)", flush=True)
    sys.exit(0)

# ---- 4. PoC through the node's routes
got = {"generated": [], "validated": []}


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        got[self.path.strip("/")].append(body)
        self.send_response(200); self.end_headers(); self.wfile.write(b"{}")

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 9009), Hook)
threading.Thread(target=srv.serve_forever, daemon=True).start()
head = dict(block_hash="0xabc123", block_height=100, public_key="node-key", node_id=0, node_count=1)
show("poc_versions", http_.get(f"{BASE}/api/v1/pow/versions").json())
show("poc_init", http_.post(f"{BASE}/api/v1/pow/init/generate",
                            json=dict(head, batch_size=8, params=dict(model="video"), url="http://127.0.0.1:9009")).json())
time.sleep(int(env("POC_SECONDS", "90")))
status = http_.get(f"{BASE}/api/v1/pow/status").json()
show("poc_status", dict(status=status["status"], stats=status["stats"]))
show("poc_stop", http_.post(f"{BASE}/api/v1/pow/stop").json())
arts = [a for p in got["generated"] for a in p["artifacts"]]
show("poc_callbacks", dict(batches=len(got["generated"]), artifacts=len(arts), artifact_chars=len(arts[0]["vector_b64"]),
                           per_minute=round(60 * status["stats"]["nonces_per_second"], 1)))
sample = arts[:32]
body = dict(head, nonces=[a["nonce"] for a in sample], wait=True, validation=dict(artifacts=sample),
            stat_test=dict(dist_threshold=0.04, p_mismatch=0.001, fraud_threshold=0.01))
r = http_.post(f"{BASE}/api/v1/pow/generate", json=body).json()
show("poc_replay_same_node", dict(n_total=r["n_total"], n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"],
                                  flips=stat([max(p["flips"]) for p in r["per_nonce"]])))
r = http_.post(f"{BASE}/api/v1/pow/generate", json=dict(body, block_hash="0xother")).json()
show("poc_replay_other_block", dict(n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"]))
q = http_.post(f"{BASE}/api/v1/pow/generate", json=dict(body, wait=False, url="http://127.0.0.1:9009")).json()
for _ in range(180):
    if got["validated"]:
        break
    time.sleep(1)
show("poc_queued", dict(queued=q["status"], callback=bool(got["validated"]),
                        polled=http_.get(f"{BASE}/api/v1/pow/generate/{q['request_id']}").json()["status"]))
print("NODE-TEST-DONE", flush=True)
