"""test-node.py BASE_URL OUT.json: drive a running video node over HTTP, for any model.

  1. the usual route of the engine and the route with a commitment give the same video;
  2. the node validates its own generation: one secret call, then all calls;
  3. requests that must fail: another prompt, another seed, a changed video, a changed commitment;
  4. PoC with a callback receiver, and replays (SKIP_POC=1 leaves it out).

REQUEST is the form of the engine route /v1/videos/sync as JSON. OTHER_PROMPT is optional."""
import hashlib
import http.server
import json
import os
import sys
import threading
import time

import httpx

BASE, OUT = sys.argv[1], sys.argv[2]
env = os.environ.get
form = {k: v if isinstance(v, str) else json.dumps(v) for k, v in json.loads(env("REQUEST")).items()}
OTHER = env("OTHER_PROMPT", "Aerial shot of waves breaking on a black sand beach, slow motion")
report, c = {}, httpx.Client(timeout=7200)


def show(name, value):
    report[name] = value
    print(f"{name}: {json.dumps(value)[:700]}", flush=True)
    json.dump(report, open(OUT, "w"), indent=1)


def check(request, commitment, **kw):
    t0 = time.time()
    r = c.post(f"{BASE}/v1/videos/validation", json=dict(request=request, commitment=commitment, executor_url=BASE, **kw))
    out = r.json() if r.status_code == 200 else dict(http=r.status_code, detail=r.text[:300])
    return dict(out, seconds=round(time.time() - t0, 1))


# ---- 1. inference
t0 = time.time()
plain = c.post(f"{BASE}/v1/videos/sync", files={k: (None, v) for k, v in form.items()})
show("engine_route", dict(http=plain.status_code, seconds=round(time.time() - t0, 1), bytes=len(plain.content),
                          error="" if plain.status_code == 200 else plain.text[:300]))
t0 = time.time()
r = c.post(f"{BASE}/v1/videos/committed", files={k: (None, v) for k, v in form.items()})
if r.status_code != 200:
    show("committed", dict(http=r.status_code, detail=r.text[:600]))
    sys.exit("generation failed")
gen = r.json()
request, commitment = gen["request"], gen["commitment"]
seconds = round(time.time() - t0, 1)
video = c.get(f"{BASE}/v1/videos/committed/{gen['id']}/content").content
tape = c.get(f"{BASE}/v1/videos/committed/{gen['id']}/tape").content
open(OUT + ".mp4", "wb").write(video)
show("committed", dict(seconds=seconds, model=gen["model"], calls=commitment["calls"], video_bytes=len(video),
                       tape_mb=round(len(tape) / 1e6, 2), request=request))

# ---- 2. the node validates its own generation
show("self_secret_call", check(request, commitment))
full = check(request, commitment, call="all")
rows = full.pop("rows", [])
show("self_all_calls", dict(full, checks=len(rows), error_median=sorted(r["error"] for r in rows)[len(rows) // 2] if rows else None,
                            error_max=max((r["error"] for r in rows), default=None),
                            link_first=rows[0]["link"] if rows else None, link_last=rows[-1]["link"] if rows else None))
json.dump(rows, open(OUT + ".rows.json", "w"))

# ---- 3. requests that must fail
half = commitment["calls"] // 2
show("other_prompt", check(dict(request, prompt=OTHER), commitment, call=half))
show("other_seed", check(dict(request, seed=request["seed"] + 1), commitment, call=half))
show("changed_commitment", check(request, dict(commitment, tape="00" * 32), call=0))
show("changed_video", check(request, dict(commitment, video=hashlib.sha256(b"x").hexdigest()), call=0))
if env("SKIP_POC"):
    print("NODE-TEST-DONE (PoC skipped)", flush=True)
    sys.exit(0)

# ---- 4. PoC
got = {"generated": [], "validated": []}


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        got[self.path.strip("/")].append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(200); self.end_headers(); self.wfile.write(b"{}")

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 9009), Hook)
threading.Thread(target=srv.serve_forever, daemon=True).start()
show("poc_selftest", c.get(f"{BASE}/api/v1/pow/selftest").json())
head = dict(block_hash="0xabc123", block_height=100, public_key="node-key", node_id=0, node_count=1)
show("poc_init", c.post(f"{BASE}/api/v1/pow/init/generate",
                        json=dict(head, batch_size=8, params=dict(model="video"), url="http://127.0.0.1:9009")).json())
time.sleep(int(env("POC_SECONDS", "45")))
status = c.get(f"{BASE}/api/v1/pow/status").json()
show("poc_status", dict(status=status["status"], stats=status["stats"]))
show("poc_stop", c.post(f"{BASE}/api/v1/pow/stop").json())
arts = [a for p in got["generated"] for a in p["artifacts"]][:16]
body = dict(head, nonces=[a["nonce"] for a in arts], wait=True, validation=dict(artifacts=arts),
            stat_test=dict(dist_threshold=0.04, p_mismatch=0.001, fraud_threshold=0.01))
r = c.post(f"{BASE}/api/v1/pow/generate", json=body).json()
show("poc_replay", dict(n_total=r["n_total"], n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"]))
r = c.post(f"{BASE}/api/v1/pow/generate", json=dict(body, block_hash="0xother")).json()
show("poc_replay_other_block", dict(n_mismatch=r["n_mismatch"], fraud=r["fraud_detected"]))
print("NODE-TEST-DONE", flush=True)
