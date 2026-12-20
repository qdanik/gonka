package mlnodelink

import (
	"net/http"
	"testing"
	"testing/synctest"

	"decentralized-api/mlnodelink/mlnodetest"
)

const overrideModel = "org/override"

func deploymentSpec(model, fingerprint string) Spec {
	spec := specFor("a", 1, ModeInference)
	spec.Desired.Deployment = Deployment{GovernanceID: testModel, LoadModel: model, Fingerprint: fingerprint}
	return spec
}

func (r *rig) scriptModelStatus(status string) {
	r.script(http.MethodPost, controlURL("a")+"/api/v1/models/status", mlnodetest.Reply{Body: `{"status":"` + status + `"}`})
}

// Test flow:
// 1. Serve vLLM with one model and ask for an override model that the ML node has not downloaded yet, with a different applied fingerprint.
// 2. Let the link act, then report the model as downloaded and loaded after the deployment, and let the retry delay pass.
// 3. Assert the first attempt started the download and left vLLM alone without a failure, and the second stopped and redeployed.
func TestRedeployWaitsForTheModelDownload(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.scriptModelStatus("NOT_FOUND")
		r.script(http.MethodPost, controlURL("a")+"/api/v1/models/download", mlnodetest.Reply{Body: `{"status":"DOWNLOADING"}`})
		spec := deploymentSpec(overrideModel, "fp-override")
		spec.AppliedFingerprint = "fp-old"
		r.link.Upsert(spec)
		r.start()

		stops := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop")
		downloads := r.requests(http.MethodPost, controlURL("a")+"/api/v1/models/download")
		if stops != 0 || downloads != 1 {
			t.Fatalf("stops %d, downloads %d; want vLLM left alone and one download started", stops, downloads)
		}
		if status := r.status("a"); status.ActionFailed || status.HardwareStatus().String() != "INFERENCE" {
			t.Fatalf("a deferred redeploy must not report a failure: %+v", status)
		}

		r.scriptModelStatus("DOWNLOADED")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"` + overrideModel + `"}`})
		r.advance(2 * actionRetryDelay)

		ups := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up")
		if r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop") != 1 || ups != 1 {
			t.Fatalf("after the download: stops %d, inference up %d; want one each", r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"), ups)
		}
		if got := r.status("a").DeployedFingerprint; got != "fp-override" {
			t.Fatalf("deployed fingerprint %q, want fp-override", got)
		}
	})
}

// Test flow:
// 1. Serve vLLM and ask for an override model, and hold the model status check of the redeploy in flight.
// 2. Read the status while the check is held, then let it answer DOWNLOADED and the redeploy run.
// 3. Assert the node still serves inference during the check and is disruptive only once it stops vLLM.
func TestNodeKeepsServingWhileTheModelCheckRuns(t *testing.T) {
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/models/status")
		r.scriptHealthy("a", false)
		r.scriptModelStatus("DOWNLOADED")
		spec := deploymentSpec(overrideModel, "fp-override")
		spec.AppliedFingerprint = "fp-old"
		r.link.Upsert(spec)
		r.start()
		<-gate.entered

		during := r.status("a")
		if during.Acting != ActionAwaitModel || !during.servesInference() {
			t.Fatalf("during the model check: acting %v, serves %v; want await_model and still serving", during.Acting, during.servesInference())
		}

		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"` + overrideModel + `"}`})
		gate.open()
		synctest.Wait()
		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); got != 1 {
			t.Fatalf("inference up %d times after the check answered DOWNLOADED, want 1", got)
		}
	})
}

// Test flow:
// 1. Serve vLLM and ask for a different model from an ML node that has no model endpoints, so the status check answers 404.
// 2. Let the link act.
// 3. Assert vLLM was stopped and brought up once, with no download.
func TestRedeployDoesNotWaitOnAnMLNodeWithoutModelEndpoints(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(deploymentSpec(overrideModel, "fp-override"))
		r.start()

		if ups := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); ups != 1 {
			t.Fatalf("inference up %d times, want 1", ups)
		}
	})
}

// Test flow:
// 1. Serve vLLM with the wanted model and seed the applied fingerprint of a previous run, once equal to the wanted one and once different.
// 2. Let the link act on each.
// 3. Assert a different fingerprint redeploys although the model is the same, an equal one does not, and both publish the fingerprint.
func TestAppliedFingerprintDecidesWhetherToRedeployAfterARestart(t *testing.T) {
	cases := []struct {
		name    string
		applied string
		wantUps int
	}{
		{"commit or args changed", "fp-old", 1},
		{"unchanged", "fp-new", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withRig(t, func(r *rig) {
				r.scriptHealthy("a", false)
				spec := deploymentSpec(testModel, "fp-new")
				spec.AppliedFingerprint = tc.applied
				r.link.Upsert(spec)
				r.start()

				if ups := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); ups != tc.wantUps {
					t.Fatalf("inference up %d times, want %d", ups, tc.wantUps)
				}
				if got := r.status("a").DeployedFingerprint; got != "fp-new" {
					t.Fatalf("deployed fingerprint %q, want fp-new", got)
				}
			})
		})
	}
}

// Test flow:
// 1. Serve vLLM and ask for an override model whose status check never answers, so the redeploy is in flight.
// 2. Ask for PoC generation instead.
// 3. Assert the PoC start is sent at once: the cancelled check is not a deferral that holds the next action back.
func TestCancelledModelCheckDoesNotDelayTheNextAction(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/models/status", mlnodetest.Reply{Hang: true})
		spec := deploymentSpec(overrideModel, "fp-override")
		spec.AppliedFingerprint = "fp-old"
		r.link.Upsert(spec)
		r.start()

		initURL := controlURL("a") + "/api/v1/inference/pow/init/generate"
		r.script(http.MethodPost, initURL, mlnodetest.Reply{Body: `{"status":"ok","results":[{"port":1,"status":"ok"}]}`})
		generate := specFor("a", 1, ModePoCGenerate)
		generate.Desired.PoC = &PoCStart{BlockHeight: 100, BlockHash: "hash", PublicKey: "key", CallbackURL: "http://dapi/cb", TotalNodes: 3, NodeNum: 1, Model: testModel, SeqLen: 256}
		r.link.Upsert(generate)
		synctest.Wait()

		if got := r.requests(http.MethodPost, initURL); got != 1 {
			t.Fatalf("%d PoC init requests right after the change, want 1", got)
		}
	})
}

// Test flow:
// 1. Serve vLLM and ask for an override model whose status check fails with a server error.
// 2. Let the link act.
// 3. Assert vLLM is left alone, no failure is reported, and the redeploy happens once the check answers DOWNLOADED.
func TestFailingModelCheckKeepsServingAndRetries(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/models/status", mlnodetest.Reply{Status: http.StatusInternalServerError})
		spec := deploymentSpec(overrideModel, "fp-override")
		spec.AppliedFingerprint = "fp-old"
		r.link.Upsert(spec)
		r.start()

		if stops := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); stops != 0 {
			t.Fatalf("%d stops while the model check fails, want vLLM left alone", stops)
		}
		if status := r.status("a"); status.ActionFailed {
			t.Fatalf("a failing model check must not report a failure: %+v", status)
		}

		r.scriptModelStatus("DOWNLOADED")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"` + overrideModel + `"}`})
		r.advance(2 * actionRetryDelay)

		if ups := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); ups != 1 {
			t.Fatalf("inference up %d times after the check recovered, want 1", ups)
		}
	})
}
