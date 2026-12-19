package mlnodeapi_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"decentralized-api/mlnodeclient"
	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/mlnodelink/mlnodetest"
)

const (
	controlURL = "http://control.test"
	servingURL = "http://serving.test"
)

type recordedRequest struct {
	server string
	method string
	path   string
	body   string
}

type recorder struct {
	mutex    sync.Mutex
	requests []recordedRequest
}

func (r *recorder) handler(server string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mutex.Lock()
		r.requests = append(r.requests, recordedRequest{server: server, method: req.Method, path: req.URL.Path, body: string(body)})
		r.mutex.Unlock()
		_, _ = w.Write([]byte("{}"))
	})
}

func (r *recorder) take() []recordedRequest {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	taken := r.requests
	r.requests = nil
	return taken
}

// Test flow:
// 1. Start a control and a serving httptest server that record every request.
// 2. For each client method, call the mlnodeclient equivalent, then the mlnodeapi one.
// 3. Assert both sent the same requests (server, method, path, body) and that each sent exactly one.
func TestWireFormatMatchesMlnodeclient(t *testing.T) {
	var rec recorder
	control := httptest.NewServer(rec.handler("control"))
	defer control.Close()
	serving := httptest.NewServer(rec.handler("serving"))
	defer serving.Close()

	ctx := context.Background()
	existingClient := mlnodeclient.NewNodeClient(control.URL, serving.URL)
	linkClient := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: control.URL, ServingURL: serving.URL}, mlnodeapi.NewTransports())
	deployment := mlnodeapi.Deployment{LoadModel: "model-a", Args: []string{"--tp", "2"}}
	initRequest := mlnodeapi.PoCInitRequest{BlockHash: "hash", BlockHeight: 7, PublicKey: "key", NodeId: 3, NodeCount: 5, PocStrongerRng: true}
	generateRequest := mlnodeapi.PoCGenerateRequest{BlockHash: "hash", BlockHeight: 7, PublicKey: "key", NodeId: 3, Nonces: []int64{1, 2}}

	cases := []struct {
		name        string
		viaExisting func() error
		viaLink     func() error
		wantLen     int
	}{
		{"state", func() error { _, err := existingClient.NodeState(ctx); return err }, func() error { _, err := linkClient.State(ctx); return err }, 1},
		{"serving health", func() error { _, err := existingClient.InferenceHealth(ctx); return err }, func() error { return linkClient.ServingHealth(ctx) }, 1},
		{"loaded models", func() error { _, err := existingClient.GetLoadedModels(ctx); return err }, func() error { _, err := linkClient.LoadedModels(ctx); return err }, 1},
		{"stop", func() error { return existingClient.Stop(ctx) }, func() error { return linkClient.Stop(ctx) }, 1},
		{"inference up", func() error { return existingClient.InferenceUp(ctx, "model-a", []string{"--tp", "2"}) }, func() error { return linkClient.InferenceUp(ctx, deployment) }, 1},
		{"poc status", func() error { _, err := existingClient.GetPowStatusV2(ctx); return err }, func() error { _, err := linkClient.PoCStatus(ctx); return err }, 1},
		{"poc init", func() error { _, err := existingClient.InitGenerateV2(ctx, initRequest); return err }, func() error { _, err := linkClient.PoCInit(ctx, initRequest); return err }, 1},
		{"poc generate", func() error { _, err := existingClient.GenerateV2(ctx, generateRequest); return err }, func() error { _, err := linkClient.PoCGenerate(ctx, generateRequest); return err }, 1},
		{"poc stop", func() error { _, err := existingClient.StopPowV2(ctx); return err }, func() error { _, err := linkClient.PoCStop(ctx); return err }, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec.take()
			if err := tc.viaExisting(); err != nil {
				t.Fatalf("mlnodeclient call: %v", err)
			}
			want := rec.take()
			if err := tc.viaLink(); err != nil {
				t.Fatalf("mlnodeapi call: %v", err)
			}
			got := rec.take()
			if len(want) != tc.wantLen || len(got) != tc.wantLen {
				t.Fatalf("request count: mlnodeclient %d, mlnodeapi %d, want %d", len(want), len(got), tc.wantLen)
			}
			for i := range want {
				if want[i] != got[i] {
					t.Fatalf("request %d differs:\n mlnodeclient %+v\n mlnodeapi    %+v", i, want[i], got[i])
				}
			}
		})
	}
}

// Test flow:
// 1. Script a state answer that carries poc_validation_inference.
// 2. Read the state through the fake.
// 3. Assert the capability flag, mode, version and loaded model are decoded.
func TestStateDecodesCapability(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, controlURL+"/api/v1/state", mlnodetest.Reply{
		Body: `{"state":"INFERENCE","version":"v1","poc_validation_inference":true,"loaded_model":"model-a"}`,
	})
	client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	state, err := client.State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	want := mlnodeapi.State{State: mlnodeapi.StateInference, Version: "v1", PoCValidationInference: true, LoadedModel: "model-a"}
	if state != want {
		t.Fatalf("State = %+v, want %+v", state, want)
	}
}

// Test flow:
// 1. Script a 503 on the serving health route.
// 2. Call ServingHealth.
// 3. Assert a PhaseError in the status phase that wraps the HTTP code.
func TestNon2xxIsStatusPhase(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, servingURL+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable, Body: "loading"})
	client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	err := client.ServingHealth(context.Background())

	var phaseErr *mlnodeapi.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != mlnodeapi.PhaseStatus || phaseErr.Op != "serving_health" {
		t.Fatalf("err = %v, want a serving_health status PhaseError", err)
	}
	var statusErr *mlnodeapi.StatusError
	if !errors.As(err, &statusErr) || statusErr.Code != http.StatusServiceUnavailable {
		t.Fatalf("err = %v, want a wrapped 503", err)
	}
}

// Test flow:
// 1. Script a body that is not JSON on the state route.
// 2. Call State.
// 3. Assert the failure is in the body phase.
func TestMalformedBodyIsBodyPhase(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, controlURL+"/api/v1/state", mlnodetest.Reply{Body: "not json"})
	client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL}, fake.Transports())

	_, err := client.State(context.Background())

	var phaseErr *mlnodeapi.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != mlnodeapi.PhaseBody {
		t.Fatalf("err = %v, want a body PhaseError", err)
	}
}

// Test flow:
// 1. Script a valid JSON body padded to exactly the limit, then one byte over it, on the state and models routes.
// 2. Call State (control plane) and LoadedModels (serving plane).
// 3. Assert the body at the limit decodes and the body over it fails in the body phase wrapping ErrResponseTooLarge.
func TestOversizedResponseIsBodyPhase(t *testing.T) {
	padded := func(document string, size int) string { return document + strings.Repeat(" ", size-len(document)) }
	calls := map[string]struct {
		url      string
		document string
		call     func(*mlnodeapi.Client) error
	}{
		"control plane": {controlURL + "/api/v1/state", `{"state":"INFERENCE"}`, func(c *mlnodeapi.Client) error { _, err := c.State(context.Background()); return err }},
		"serving plane": {servingURL + "/v1/models", `{"data":[{"id":"m"}]}`, func(c *mlnodeapi.Client) error { _, err := c.LoadedModels(context.Background()); return err }},
	}
	for name, tc := range calls {
		t.Run(name, func(t *testing.T) {
			fake := mlnodetest.New()
			client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

			fake.Script(http.MethodGet, tc.url, mlnodetest.Reply{Body: padded(tc.document, mlnodeapi.ResponseBodyLimit)})
			if err := tc.call(client); err != nil {
				t.Fatalf("body at the limit: err = %v, want nil", err)
			}

			fake.Script(http.MethodGet, tc.url, mlnodetest.Reply{Body: padded(tc.document, mlnodeapi.ResponseBodyLimit+1)})
			err := tc.call(client)
			var phaseErr *mlnodeapi.PhaseError
			if !errors.As(err, &phaseErr) || phaseErr.Phase != mlnodeapi.PhaseBody || !errors.Is(err, mlnodeapi.ErrResponseTooLarge) {
				t.Fatalf("body over the limit: err = %v, want a body PhaseError wrapping ErrResponseTooLarge", err)
			}
		})
	}
}

// Test flow:
// 1. In a synctest bubble, script a hang on the serving health route and start ServingHealth.
// 2. Wait until the request is blocked, then cancel its context.
// 3. Assert the failure names the first_byte phase and wraps the context error; no timer is involved.
func TestHungRequestIsFirstBytePhase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := mlnodetest.New()
		fake.Script(http.MethodGet, servingURL+"/health", mlnodetest.Reply{Hang: true})
		client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)

		go func() { result <- client.ServingHealth(ctx) }()
		synctest.Wait()
		cancel()
		err := <-result

		var phaseErr *mlnodeapi.PhaseError
		if !errors.As(err, &phaseErr) || phaseErr.Phase != mlnodeapi.PhaseFirstByte {
			t.Fatalf("err = %v, want a first_byte PhaseError", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want it to wrap context.Canceled", err)
		}
	})
}

// Test flow:
// 1. Script a refused connection on the control route.
// 2. Call State.
// 3. Assert the failure is in the connect phase.
func TestRefusedConnectionIsConnectPhase(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, controlURL+"/api/v1/state", mlnodetest.Reply{Refuse: true})
	client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL}, fake.Transports())

	_, err := client.State(context.Background())

	var phaseErr *mlnodeapi.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != mlnodeapi.PhaseConnect {
		t.Fatalf("err = %v, want a connect PhaseError", err)
	}
}

// Test flow:
// 1. Script health on the serving host and readiness on the control host.
// 2. Call ServingHealth and Ready.
// 3. Assert each request reached its own host, and that a 503 on /readyz is "not ready" without an error.
func TestHealthAndReadyUseTheirOwnPlane(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, servingURL+"/health", mlnodetest.Reply{})
	fake.Script(http.MethodGet, controlURL+"/readyz", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
	client := mlnodeapi.New(mlnodeapi.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	if err := client.ServingHealth(context.Background()); err != nil {
		t.Fatalf("ServingHealth: %v", err)
	}
	ready, err := client.Ready(context.Background())
	if err != nil || ready {
		t.Fatalf("Ready = %v, %v; want false, nil", ready, err)
	}

	got := fake.Requests()
	if len(got) != 2 || got[0].Host != "serving.test" || got[1].Host != "control.test" {
		t.Fatalf("requests = %+v, want serving then control", got)
	}
}
