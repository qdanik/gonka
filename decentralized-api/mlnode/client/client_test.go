package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"

	"decentralized-api/mlnode/client"
	"decentralized-api/mlnode/mlnodetest"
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
// 2. Call each client method once.
// 3. Assert each call sent exactly one request with the server, method, path and body the ML node API expects.
func TestWireFormat(t *testing.T) {
	var rec recorder
	control := httptest.NewServer(rec.handler("control"))
	defer control.Close()
	serving := httptest.NewServer(rec.handler("serving"))
	defer serving.Close()

	ctx := context.Background()
	api := client.New(client.Endpoint{ControlURL: control.URL, ServingURL: serving.URL}, client.NewTransports())
	deployment := client.Deployment{LoadModel: "model-a", Args: []string{"--tp", "2"}}
	initRequest := client.PoCInitGenerateRequestV2{BlockHash: "hash", BlockHeight: 7, PublicKey: "key", NodeId: 3, NodeCount: 5, PocStrongerRng: true}
	generateRequest := client.PoCGenerateRequestV2{BlockHash: "hash", BlockHeight: 7, PublicKey: "key", NodeId: 3, Nonces: []int64{1, 2}}
	commit := "abc"
	model := client.Model{HfRepo: "org/model", HfCommit: &commit}
	const modelBody = `{"hf_repo":"org/model","hf_commit":"abc"}`

	cases := []struct {
		name string
		call func() error
		want recordedRequest
	}{
		{"state", func() error { _, err := api.State(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/state", ""}},
		{"serving health", func() error { return api.ServingHealth(ctx) }, recordedRequest{"serving", http.MethodGet, "/health", ""}},
		{"loaded models", func() error { _, err := api.LoadedModels(ctx); return err }, recordedRequest{"serving", http.MethodGet, "/v1/models", ""}},
		{"stop", func() error { return api.Stop(ctx) }, recordedRequest{"control", http.MethodPost, "/api/v1/stop", ""}},
		{"inference up", func() error { return api.InferenceUp(ctx, deployment) }, recordedRequest{"control", http.MethodPost, "/api/v1/inference/up", `{"model":"model-a","dtype":"auto","additional_args":["--tp","2"]}`}},
		{"poc status", func() error { _, err := api.PoCStatus(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/inference/pow/status", ""}},
		{"poc init", func() error { _, err := api.PoCInit(ctx, initRequest); return err }, recordedRequest{"control", http.MethodPost, "/api/v1/inference/pow/init/generate", `{"block_hash":"hash","block_height":7,"public_key":"key","node_id":3,"node_count":5,"params":{"model":"","seq_len":0},"poc_stronger_rng":true}`}},
		{"poc generate", func() error { _, err := api.PoCGenerate(ctx, generateRequest); return err }, recordedRequest{"control", http.MethodPost, "/api/v1/inference/pow/generate", `{"block_hash":"hash","block_height":7,"public_key":"key","node_id":3,"node_count":0,"nonces":[1,2],"params":{"model":"","seq_len":0}}`}},
		{"poc stop", func() error { _, err := api.PoCStop(ctx); return err }, recordedRequest{"control", http.MethodPost, "/api/v1/inference/pow/stop", `{}`}},
		{"model status", func() error { _, err := api.CheckModelStatus(ctx, model); return err }, recordedRequest{"control", http.MethodPost, "/api/v1/models/status", modelBody}},
		{"model download", func() error { _, err := api.DownloadModel(ctx, model); return err }, recordedRequest{"control", http.MethodPost, "/api/v1/models/download", modelBody}},
		{"model delete", func() error { _, err := api.DeleteModel(ctx, model); return err }, recordedRequest{"control", http.MethodDelete, "/api/v1/models", modelBody}},
		{"model list", func() error { _, err := api.ListModels(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/models/list", ""}},
		{"disk space", func() error { _, err := api.GetDiskSpace(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/models/space", ""}},
		{"gpu devices", func() error { _, err := api.GetGPUDevices(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/gpu/devices", ""}},
		{"gpu driver", func() error { _, err := api.GetGPUDriver(ctx); return err }, recordedRequest{"control", http.MethodGet, "/api/v1/gpu/driver", ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec.take()
			if err := tc.call(); err != nil {
				t.Fatalf("call: %v", err)
			}
			got := rec.take()
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("requests = %+v, want exactly %+v", got, tc.want)
			}
		})
	}
}

// Test flow:
// 1. Script 404 on the model status route, 405 on the GPU devices route and 500 on the GPU driver route.
// 2. Call all three.
// 3. Assert the 404 and the 405 match ErrNotImplemented and the 500 does not.
func TestOldMLNodeEndpointsAreNotImplemented(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodPost, controlURL+"/api/v1/models/status", mlnodetest.Reply{Status: http.StatusNotFound})
	fake.Script(http.MethodGet, controlURL+"/api/v1/gpu/devices", mlnodetest.Reply{Status: http.StatusMethodNotAllowed})
	fake.Script(http.MethodGet, controlURL+"/api/v1/gpu/driver", mlnodetest.Reply{Status: http.StatusInternalServerError})
	api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())
	ctx := context.Background()

	_, statusErr := api.CheckModelStatus(ctx, client.Model{HfRepo: "org/model"})
	_, devicesErr := api.GetGPUDevices(ctx)
	_, driverErr := api.GetGPUDriver(ctx)

	if !errors.Is(statusErr, client.ErrNotImplemented) || !errors.Is(devicesErr, client.ErrNotImplemented) {
		t.Fatalf("404 and 405 must match ErrNotImplemented, got %v and %v", statusErr, devicesErr)
	}
	if errors.Is(driverErr, client.ErrNotImplemented) {
		t.Fatalf("a 500 must not match ErrNotImplemented, got %v", driverErr)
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
	api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	state, err := api.State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	want := client.State{State: client.StateInference, Version: "v1", PoCValidationInference: true, LoadedModel: "model-a"}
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
	api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	err := api.ServingHealth(context.Background())

	var phaseErr *client.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseStatus || phaseErr.Op != "serving_health" {
		t.Fatalf("err = %v, want a serving_health status PhaseError", err)
	}
	var statusErr *client.StatusError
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
	api := client.New(client.Endpoint{ControlURL: controlURL}, fake.Transports())

	_, err := api.State(context.Background())

	var phaseErr *client.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseBody {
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
		call     func(*client.Client) error
	}{
		"control plane": {controlURL + "/api/v1/state", `{"state":"INFERENCE"}`, func(c *client.Client) error { _, err := c.State(context.Background()); return err }},
		"serving plane": {servingURL + "/v1/models", `{"data":[{"id":"m"}]}`, func(c *client.Client) error { _, err := c.LoadedModels(context.Background()); return err }},
	}
	for name, tc := range calls {
		t.Run(name, func(t *testing.T) {
			fake := mlnodetest.New()
			api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

			fake.Script(http.MethodGet, tc.url, mlnodetest.Reply{Body: padded(tc.document, client.ResponseBodyLimit)})
			if err := tc.call(api); err != nil {
				t.Fatalf("body at the limit: err = %v, want nil", err)
			}

			fake.Script(http.MethodGet, tc.url, mlnodetest.Reply{Body: padded(tc.document, client.ResponseBodyLimit+1)})
			err := tc.call(api)
			var phaseErr *client.PhaseError
			if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseBody || !errors.Is(err, client.ErrResponseTooLarge) {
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
		api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)

		go func() { result <- api.ServingHealth(ctx) }()
		synctest.Wait()
		cancel()
		err := <-result

		var phaseErr *client.PhaseError
		if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseFirstByte {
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
	api := client.New(client.Endpoint{ControlURL: controlURL}, fake.Transports())

	_, err := api.State(context.Background())

	var phaseErr *client.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseConnect {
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
	api := client.New(client.Endpoint{ControlURL: controlURL, ServingURL: servingURL}, fake.Transports())

	if err := api.ServingHealth(context.Background()); err != nil {
		t.Fatalf("ServingHealth: %v", err)
	}
	ready, err := api.Ready(context.Background())
	if err != nil || ready {
		t.Fatalf("Ready = %v, %v; want false, nil", ready, err)
	}

	got := fake.Requests()
	if len(got) != 2 || got[0].Host != "serving.test" || got[1].Host != "control.test" {
		t.Fatalf("requests = %+v, want serving then control", got)
	}
}

// Test flow:
// 1. Build the errors a call to an ML node can fail with: 502, 503, 500 and 504 answers, a refused connection, a cut-off connection, a deadline and a cancel, bare and wrapped.
// 2. Classify each with Unavailable.
// 3. Assert only 502, 503, a refused connection and a cut-off connection without a deadline or cancel are unavailable.
func TestUnavailableMeansTheMLNodeWasNotAnswering(t *testing.T) {
	phase := func(phase client.Phase, cause error) error {
		return &client.PhaseError{Op: "stop", Phase: phase, Err: cause}
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"502", &client.StatusError{Code: http.StatusBadGateway}, true},
		{"503", &client.StatusError{Code: http.StatusServiceUnavailable}, true},
		{"500", &client.StatusError{Code: http.StatusInternalServerError}, false},
		{"504", &client.StatusError{Code: http.StatusGatewayTimeout}, false},
		{"502 wrapped", fmt.Errorf("inference up: %w", phase(client.PhaseStatus, &client.StatusError{Code: http.StatusBadGateway})), true},
		{"refused", phase(client.PhaseConnect, mlnodetest.ErrRefused), true},
		{"eof", phase(client.PhaseFirstByte, io.EOF), true},
		{"unexpected eof", phase(client.PhaseBody, io.ErrUnexpectedEOF), true},
		{"reset", phase(client.PhaseBody, syscall.ECONNRESET), true},
		{"dial deadline", phase(client.PhaseConnect, context.DeadlineExceeded), false},
		{"first byte deadline", phase(client.PhaseFirstByte, context.DeadlineExceeded), false},
		{"canceled", phase(client.PhaseConnect, context.Canceled), false},
		{"malformed body", phase(client.PhaseBody, errors.New("invalid character")), false},
	}
	for _, tc := range cases {
		if got := client.Unavailable(tc.err); got != tc.want {
			t.Errorf("%s: Unavailable = %v, want %v", tc.name, got, tc.want)
		}
	}
}
