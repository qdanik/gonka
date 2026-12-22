package mlnode

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnode/client"
	"decentralized-api/mlnode/mlnodetest"
)

const (
	testModel            = "model-a"
	testSubscriberBuffer = 64
)

type rig struct {
	t    *testing.T
	fake *mlnodetest.Fake
	link *Service
	stop context.CancelFunc
}

func controlURL(name string) string { return "http://control-" + name + ".test" }
func servingURL(name string) string { return "http://serving-" + name + ".test" }

func (r *rig) script(method, rawURL string, reply mlnodetest.Reply) {
	r.fake.Script(method, rawURL, reply)
}

func (r *rig) scriptHealthy(name string, capable bool) {
	control, serving := controlURL(name), servingURL(name)
	r.script(http.MethodGet, control+"/api/v1/state", mlnodetest.Reply{Body: fmt.Sprintf(`{"state":"INFERENCE","version":"v1","poc_validation_inference":%t,"loaded_model":%q}`, capable, testModel)})
	r.script(http.MethodGet, control+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"IDLE"}`})
	r.script(http.MethodGet, serving+"/health", mlnodetest.Reply{})
	r.script(http.MethodPost, control+"/api/v1/inference/pow/stop", mlnodetest.Reply{Body: `{"status":"stopped"}`})
	r.script(http.MethodPost, control+"/api/v1/inference/pow/generate", mlnodetest.Reply{Body: `{"status":"queued"}`})
	r.script(http.MethodPost, control+"/api/v1/stop", mlnodetest.Reply{})
	r.script(http.MethodPost, control+"/api/v1/inference/up", mlnodetest.Reply{})
}

func specFor(name string, number uint64, mode Mode) Spec {
	return Spec{
		Node:          NodeID(name),
		NodeNum:       number,
		Endpoint:      Endpoint{ControlURL: controlURL(name), ServingURL: servingURL(name)},
		MaxConcurrent: 8,
		Desired:       Desired{Mode: mode, Stage: 100, Deployment: Deployment{GovernanceID: testModel, LoadModel: testModel}},
	}
}

func (r *rig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.stop = cancel
	if err := r.link.Start(ctx); err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	synctest.Wait()
}

func (r *rig) advance(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (r *rig) status(name string) Status {
	status, found := r.link.Status(NodeID(name))
	if !found {
		r.t.Fatalf("no status for %s", name)
	}
	return status
}

func (r *rig) requests(method, rawURL string) int {
	return r.fake.Count(method, rawURL)
}

func (r *rig) outcome(name string, kind OutcomeKind) {
	r.link.ReportOutcome(NodeID(name), Outcome{At: time.Now(), Kind: kind})
}

func (r *rig) verdict(number int) {
	r.link.RecordVerdict(testModel, client.ValidatedResultV2{BlockHeight: 100, PublicKey: "validatee", NodeId: number})
}

func (r *rig) dispatch(name string) error {
	return r.link.DispatchValidation(context.Background(), NodeID(name), ValidationJob{
		Key:     JobKey{Stage: 100, Model: testModel, Validatee: "validatee"},
		Request: client.PoCGenerateRequestV2{BlockHeight: 100, PublicKey: "validatee"},
	})
}

func withRig(t *testing.T, body func(r *rig)) {
	withRigConfig(t, DefaultConfig(), body)
}

func withRigConfig(t *testing.T, cfg Config, body func(r *rig)) {
	synctest.Test(t, func(t *testing.T) {
		fake := mlnodetest.New()
		link, err := New(cfg, Deps{Transports: fake.Transports()})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		r := &rig{t: t, fake: fake, link: link, stop: func() {}}
		defer func() {
			r.stop()
			link.Stop()
		}()
		body(r)
	})
}

type actionGate struct {
	inner   http.RoundTripper
	suffix  string
	held    atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (g *actionGate) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, g.suffix) && g.held.CompareAndSwap(false, true) {
		close(g.entered)
		<-g.release
	}
	return g.inner.RoundTrip(req)
}

func (g *actionGate) open() { close(g.release) }

func (g *actionGate) arm() { g.held.Store(false) }

// gateProbes returns a gate on the probe calls that holds nothing until armed, then holds the next request for suffix.
func (r *rig) gateProbes(suffix string) *actionGate {
	base := r.fake.Transports()
	gate := &actionGate{inner: base.Probe.Transport, suffix: suffix, entered: make(chan struct{}), release: make(chan struct{})}
	gate.held.Store(true)
	link, err := New(DefaultConfig(), Deps{Transports: &client.Transports{Probe: &http.Client{Transport: gate}, Action: base.Action}})
	if err != nil {
		r.t.Fatalf("New: %v", err)
	}
	r.link = link
	return gate
}

func (r *rig) holdFirstAction(suffix string) *actionGate {
	base := r.fake.Transports()
	gate := &actionGate{inner: base.Action.Transport, suffix: suffix, entered: make(chan struct{}), release: make(chan struct{})}
	link, err := New(DefaultConfig(), Deps{Transports: &client.Transports{Probe: base.Probe, Action: &http.Client{Transport: gate}}})
	if err != nil {
		r.t.Fatalf("New: %v", err)
	}
	r.link = link
	return gate
}
