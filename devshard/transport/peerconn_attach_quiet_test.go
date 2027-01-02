//go:build devshard_test

package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	devtest "devshard/internal/testutil"
	"devshard/logging"
	"devshard/transport/rpcpb"
	"devshard/transport/rpcpb/rpcpbconnect"
)

const (
	attachQuietStepOK               = "ok"
	attachQuietStepBare429          = "bare429"
	attachQuietStepBare503          = "bare503"
	attachQuietStepTooLarge         = "toolarge"
	attachQuietStepDeadDoor         = "deaddoor"
	attachQuietStepRetryAfterPrefix = "retryafter:"
	attachQuietBaseURL              = "http://peer.test"
)

type attachQuietLine struct {
	at    time.Duration
	level string
	msg   string
	kv    map[string]any
}

type attachQuietRig struct {
	host           string
	start          time.Time
	limit          time.Duration
	maxSleeps      int
	jitter         func(time.Duration) time.Duration
	watchFail      bool
	stopOnRecovery bool
	reviveDoor     bool
	dropOnFailure  bool
	doorAway       time.Duration
	observe        func()
	pc             *PeerConn

	mu      sync.Mutex
	now     time.Time
	slept   []time.Duration
	lines   []attachQuietLine
	steps   []string
	calls   int
	stop    chan struct{}
	stopped bool
}

func (r *attachQuietRig) Now() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

func (r *attachQuietRig) finish() {
	if !r.stopped {
		r.stopped = true
		close(r.stop)
	}
}

func (r *attachQuietRig) observed() {
	if r.observe != nil {
		r.observe()
	}
}

func (r *attachQuietRig) sleep(ctx context.Context, d time.Duration) error {
	r.observed()
	r.mu.Lock()
	r.slept = append(r.slept, d)
	over := r.now.Add(d).Sub(r.start) > r.limit || (r.maxSleeps > 0 && len(r.slept) > r.maxSleeps)
	if !over {
		r.now = r.now.Add(d)
		r.mu.Unlock()
		r.observed()
		return ctx.Err()
	}
	r.finish()
	r.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

func (r *attachQuietRig) record(level, msg string, kv []any) {
	m := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[fmt.Sprint(kv[i])] = kv[i+1]
	}
	if m["host"] != r.host {
		return
	}
	if r.dropOnFailure && msg == "peer rpc attach failed" {
		r.pc.addDoor("escrow-1")
		r.pc.dropDoor("escrow-1")
	}
	if r.reviveDoor && msg == "peer rpc has no attach door" {
		r.mu.Lock()
		r.now = r.now.Add(r.doorAway)
		r.mu.Unlock()
		if r.dropOnFailure {
			r.pc.addDoor("escrow-1")
		} else {
			r.pc.reviveDoor("escrow-1")
		}
	}
	if level == "INFO" {
		r.observed()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, attachQuietLine{at: r.now.Sub(r.start), level: level, msg: msg, kv: m})
	if level == "INFO" && r.stopOnRecovery {
		r.finish()
	}
}

func (r *attachQuietRig) Info(msg string, kv ...any)  { r.record("INFO", msg, kv) }
func (r *attachQuietRig) Warn(msg string, kv ...any)  { r.record("WARN", msg, kv) }
func (r *attachQuietRig) Error(msg string, kv ...any) {}
func (r *attachQuietRig) Debug(msg string, kv ...any) {}

func (r *attachQuietRig) Attach(_ context.Context, _ *connect.Request[rpcpb.AttachRequest]) (*connect.Response[rpcpb.AttachResponse], error) {
	step := r.nextStep()
	if step == attachQuietStepDeadDoor {
		ce := connect.NewError(connect.CodeFailedPrecondition, errors.New("escrow is not open on this host"))
		ce.Meta().Set(HeaderDevshardError, DevshardErrorEscrowNotFound)
		return nil, ce
	}
	if step == attachQuietStepTooLarge {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("attach request too large"))
	}
	if after, ok := strings.CutPrefix(step, attachQuietStepRetryAfterPrefix); ok {
		ce := connect.NewError(connect.CodeResourceExhausted, errors.New("too many attach attempts"))
		ce.Meta().Set("Retry-After", after)
		return nil, ce
	}
	return connect.NewResponse(&rpcpb.AttachResponse{SessionToken: []byte("token")}), nil
}

func (r *attachQuietRig) Watch(ctx context.Context, _ *connect.Request[rpcpb.WatchRequest], stream *connect.ServerStream[rpcpb.SessionEvent]) error {
	if r.watchFail {
		return connect.NewError(connect.CodeUnavailable, errors.New("watch down"))
	}
	if err := stream.Send(&rpcpb.SessionEvent{Event: &rpcpb.SessionEvent_Beat{Beat: &rpcpb.Heartbeat{}}}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func (r *attachQuietRig) nextStep() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	i := min(r.calls, len(r.steps)-1)
	r.calls++
	return r.steps[i]
}

func (r *attachQuietRig) peekStep() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.steps[min(r.calls, len(r.steps)-1)]
}

type memListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func newMemListener() *memListener {
	return &memListener{conns: make(chan net.Conn), done: make(chan struct{})}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *memListener) Addr() net.Addr { return &net.UnixAddr{Name: "mem", Net: "mem"} }

func (l *memListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func runAttachQuiet(t *testing.T, steps []string, rig *attachQuietRig) *attachQuietRig {
	t.Helper()
	rig.host = "gonka1quiet" + strings.ReplaceAll(t.Name(), "/", "_")
	rig.start = time.Unix(1_000_000, 0)
	rig.steps = steps
	rig.stop = make(chan struct{})
	if rig.limit == 0 {
		rig.limit = time.Hour
	}
	rig.now = rig.start

	path, handler := rpcpbconnect.NewPeerAuthServiceHandler(rig)
	mux := http.NewServeMux()
	mux.Handle(path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/Attach") {
			switch rig.peekStep() {
			case attachQuietStepBare429:
				rig.nextStep()
				http.Error(w, "slow down", http.StatusTooManyRequests)
				return
			case attachQuietStepBare503:
				rig.nextStep()
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	mem := newMemListener()
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(mem) }()
	t.Cleanup(func() { _ = srv.Close() })

	logging.SetLogger(rig)
	t.Cleanup(func() { logging.SetLogger(discardRestLogger{}) })

	pc := NewPeerConn(PeerConnConfig{
		BaseURL:      attachQuietBaseURL,
		HostAddress:  rig.host,
		Signer:       devtest.MustGenerateKey(t),
		DirectMux:    true,
		DoorEscrowID: "escrow-1",
		WatchStale:   time.Minute,
		Now:          rig.Now,
		Sleep:        rig.sleep,
		Jitter:       rig.jitter,
		h1:           &http.Transport{DialContext: mem.dial},
	})
	t.Cleanup(pc.Close)
	rig.pc = pc
	pc.Start()

	select {
	case <-rig.stop:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for the attach loop to finish the scripted run")
	}
	return rig
}

func (r *attachQuietRig) linesOf(level string) []attachQuietLine {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []attachQuietLine
	for _, l := range r.lines {
		if l.level == level {
			out = append(out, l)
		}
	}
	return out
}

func halfJitter(d time.Duration) time.Duration { return d / 2 }

// Test flow:
// 1. A host answers every Attach with a bare HTTP 429 for three minutes of fake time.
// 2. The loop waits the default 429 wait (30s with minimum jitter) between attempts.
// 3. Failures are 7 attempts, at t+0, +30s, ... +180s.
// 4. The first failure logs a WARN at once with failures=1.
// 5. Later WARNs come at most once per minute and carry the failures since the last line.
func TestPeerConn_AttachFailureLogIsThrottled(t *testing.T) {
	rig := runAttachQuiet(t, []string{attachQuietStepBare429}, &attachQuietRig{jitter: halfJitter, limit: 3 * time.Minute})

	warns := rig.linesOf("WARN")
	require.Len(t, warns, 4, "one WARN at t+0, then one per minute")
	wantAt := []time.Duration{0, time.Minute, 2 * time.Minute, 3 * time.Minute}
	wantCount := []int{1, 2, 2, 2}
	total := 0
	for i, w := range warns {
		require.Equal(t, "peer rpc attach failed", w.msg)
		require.Equal(t, wantAt[i], w.at)
		require.Equal(t, wantCount[i], w.kv["failures"])
		require.Contains(t, fmt.Sprint(w.kv["error"]), "429")
		total += w.kv["failures"].(int)
	}
	require.Equal(t, 7, total, "every failed attempt is counted exactly once")
	require.Empty(t, rig.linesOf("INFO"))
}

// Test flow:
// 1. A host answers three Attach calls with 429, then accepts the fourth.
// 2. The attempts fail at t+0, +30s and +60s: WARN at t+0, and one throttled WARN at +60s.
// 3. The success at +90s logs one INFO "peer rpc attach recovered" with total_failures=3 and the time spent down.
func TestPeerConn_AttachRecoveryLogsOnce(t *testing.T) {
	rig := runAttachQuiet(t, []string{attachQuietStepBare429, attachQuietStepBare429, attachQuietStepBare429, attachQuietStepOK},
		&attachQuietRig{jitter: halfJitter, stopOnRecovery: true})

	require.Len(t, rig.linesOf("WARN"), 2)
	infos := rig.linesOf("INFO")
	require.Len(t, infos, 1)
	require.Equal(t, "peer rpc attach recovered", infos[0].msg)
	require.Equal(t, 3, infos[0].kv["total_failures"])
	require.Equal(t, 3*attachRateLimitDefaultWait, infos[0].kv["down"], "first failure at t+0, success at t+90s")
}

// Test flow:
// 1. A host answers Attach with each refusal shape, then keeps answering it.
// 2. The wait after the first refusal is read from the loop's injected sleep.
// 3. A 429 (bare, or resource_exhausted without Retry-After) waits at least the default 429 wait.
// 4. A Retry-After is honoured and capped at the maximum, including values that would overflow the jitter sum or the duration.
// 5. A 503 keeps the ordinary backoff of at most the 5s ceiling.
// 6. A refusal for message size is no 429, so it keeps the ordinary backoff.
// 7. A Retry-After shorter than the ordinary backoff does not shorten the wait.
func TestPeerConn_AttachWaitAfterRefusal(t *testing.T) {
	identity := func(d time.Duration) time.Duration { return d }
	cases := []struct {
		name   string
		step   string
		jitter func(time.Duration) time.Duration
		want   time.Duration
	}{
		{"bare 429 default wait", attachQuietStepBare429, halfJitter, attachRateLimitDefaultWait},
		{"bare 429 default wait with full jitter", attachQuietStepBare429, identity, attachRateLimitDefaultWait + attachRateLimitDefaultWait/2},
		{"resource exhausted without Retry-After", attachQuietStepRetryAfterPrefix, halfJitter, attachRateLimitDefaultWait},
		{"Retry-After 45s", attachQuietStepRetryAfterPrefix + "45", halfJitter, 45 * time.Second},
		{"Retry-After beyond the cap", attachQuietStepRetryAfterPrefix + "120", halfJitter, attachRateLimitMax},
		{"Retry-After with full jitter stays capped", attachQuietStepRetryAfterPrefix + "45", identity, attachRateLimitMax},
		{"Retry-After of 9000000000s", attachQuietStepRetryAfterPrefix + "9000000000", identity, attachRateLimitMax},
		{"Retry-After of " + hugeRetryAfterSeconds + "s", attachQuietStepRetryAfterPrefix + hugeRetryAfterSeconds, identity, attachRateLimitMax},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := runAttachQuiet(t, []string{tc.step}, &attachQuietRig{jitter: tc.jitter, maxSleeps: 2})
			require.Equal(t, tc.want, rig.slept[1])
		})
	}

	t.Run("503 keeps the ordinary backoff", func(t *testing.T) {
		rig := runAttachQuiet(t, []string{attachQuietStepBare503}, &attachQuietRig{jitter: halfJitter, maxSleeps: 6})
		for _, d := range rig.slept[1:6] {
			require.LessOrEqual(t, d, defaultAttachBackoffMax)
		}
	})

	t.Run("message size refusal keeps the ordinary backoff", func(t *testing.T) {
		rig := runAttachQuiet(t, []string{attachQuietStepTooLarge}, &attachQuietRig{jitter: halfJitter, maxSleeps: 3})
		require.LessOrEqual(t, rig.slept[1], defaultAttachBackoffMax)
	})

	t.Run("short Retry-After keeps the saturated ordinary backoff", func(t *testing.T) {
		steps := append(slices.Repeat([]string{attachQuietStepBare503}, 8), attachQuietStepRetryAfterPrefix+"1")
		rig := runAttachQuiet(t, steps, &attachQuietRig{jitter: halfJitter, maxSleeps: 10})
		require.Equal(t, defaultAttachBackoffMax/2, rig.slept[9], "the ordinary wait is jitter(5s), longer than the 1s ask")
	})
}

// Test flow:
// 1. A host answers 429 once, accepts the next Attach, then refuses with 503 while its Watch fails at once.
// 2. The wait after the 429 is the default 429 wait.
// 3. Every wait after the success is back to the ordinary 5s ceiling, so the 429 wait applied once.
func TestPeerConn_AttachRateLimitWaitAppliesOnce(t *testing.T) {
	rig := runAttachQuiet(t, []string{attachQuietStepBare429, attachQuietStepOK, attachQuietStepBare503},
		&attachQuietRig{jitter: halfJitter, maxSleeps: 6, watchFail: true})

	require.Equal(t, attachRateLimitDefaultWait, rig.slept[1], "the 429 wait")
	for _, d := range rig.slept[2:6] {
		require.LessOrEqual(t, d, defaultAttachBackoffMax, "waits after the success are ordinary backoff")
	}
}

// Test flow:
// 1. A host refuses one Attach with 503, accepts the next, then refuses with 503 again and fails every Watch.
// 2. The first failure logs a WARN and the success logs the recovery INFO.
// 3. The failure after the recovery starts a new run, so it logs a WARN at once with failures=1.
func TestPeerConn_AttachFailureLogRestartsAfterRecovery(t *testing.T) {
	rig := runAttachQuiet(t, []string{attachQuietStepBare503, attachQuietStepOK, attachQuietStepBare503},
		&attachQuietRig{jitter: halfJitter, maxSleeps: 4, watchFail: true})

	lines := rig.linesOf("WARN")
	require.Len(t, lines, 2, "the second run is not throttled by the first")
	for _, w := range lines {
		require.Equal(t, 1, w.kv["failures"])
	}
	infos := rig.linesOf("INFO")
	require.Len(t, infos, 1)
	require.Equal(t, 1, infos[0].kv["total_failures"])
	require.Less(t, lines[0].at, infos[0].at)
	require.LessOrEqual(t, infos[0].at, lines[1].at)
}

// Test flow:
// 1. A host refuses the first Attach with a dead door, and a caller revives the door the moment the loop finds none.
// 2. The next Attach is accepted.
// 3. The wait before that Attach is the ordinary minimum backoff, not zero, so a revive cannot drive Attach faster than the host's limiter.
// 4. The first Attach of the loop, with no failure behind it, still starts at once.
func TestPeerConn_RevivedDoorWaitsMinBackoffAfterFailedAttach(t *testing.T) {
	rig := runAttachQuiet(t, []string{attachQuietStepDeadDoor, attachQuietStepOK},
		&attachQuietRig{jitter: halfJitter, reviveDoor: true, stopOnRecovery: true})

	require.Len(t, rig.slept, 2)
	require.Zero(t, rig.slept[0], "first Attach has no failure behind it")
	require.Equal(t, defaultAttachBackoffMin/2, rig.slept[1], "a revive after a failed Attach waits the minimum backoff")
}

// Test flow:
// 1. A host refuses the first Attach with a 503 or a bare 429, and the only door dies before the loop tries again.
// 2. A caller revives the door when the loop reports it has none, right away or after some fake time without a door.
// 3. The host accepts the next Attach.
// 4. After a 503 the loop waits the minimum backoff, not zero.
// 5. After a 429 it waits what is left of the 429 wait: all of it on a quick revive, less after time without a door, and the minimum backoff when the wait is spent.
func TestPeerConn_DoorRevivedBetweenAttemptsKeepsTheWait(t *testing.T) {
	cases := []struct {
		name string
		step string
		away time.Duration
		want time.Duration
	}{
		{"503 quick revive", attachQuietStepBare503, 0, defaultAttachBackoffMin / 2},
		{"429 quick revive", attachQuietStepBare429, 0, attachRateLimitDefaultWait},
		{"429 revived after 10s", attachQuietStepBare429, 10 * time.Second, 20 * time.Second},
		{"429 revived after 5m", attachQuietStepBare429, 5 * time.Minute, defaultAttachBackoffMin / 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := runAttachQuiet(t, []string{tc.step, attachQuietStepOK}, &attachQuietRig{
				jitter: halfJitter, stopOnRecovery: true, dropOnFailure: true, reviveDoor: true, doorAway: tc.away,
			})

			var warns []string
			for _, l := range rig.linesOf("WARN") {
				warns = append(warns, l.msg)
			}
			require.Contains(t, warns, "peer rpc has no attach door", "the loop found no door between the attempts")
			require.Len(t, rig.slept, 2)
			require.Equal(t, tc.want, rig.slept[1])
		})
	}
}

// Test flow:
// 1. A host answers Attach with a bare 429, then a 503, then another 429, then accepts.
// 2. RPCClient.AttachRateLimited is read when each wait starts, when it ends, and at the recovery.
// 3. Behind a 429 it reports limited with the whole 30s left, then limited with nothing left when the wait is spent.
// 4. Behind the 503, and after the success, it reports not limited.
func TestRPCClient_AttachRateLimitedFollowsTheLastAttach(t *testing.T) {
	type state struct {
		remaining time.Duration
		limited   bool
	}
	var got []state
	rig := &attachQuietRig{jitter: halfJitter, stopOnRecovery: true}
	rig.observe = func() {
		remaining, limited := (&RPCClient{conn: rig.pc}).AttachRateLimited()
		got = append(got, state{remaining, limited})
	}

	runAttachQuiet(t, []string{attachQuietStepBare429, attachQuietStepBare503, attachQuietStepBare429, attachQuietStepOK}, rig)

	require.Equal(t, []state{
		{0, false}, {0, false},
		{attachRateLimitDefaultWait, true}, {0, true},
		{0, false}, {0, false},
		{attachRateLimitDefaultWait, true}, {0, true},
		{0, false},
	}, got)
}

type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

// Test flow:
// 1. An in-memory HTTP client answers Attach with a bare 429 or 503 and a text/plain body.
// 2. A real connect-go client turns that answer into an error, over the Connect protocol and over gRPC.
// 3. Every such error is Unavailable, and only the 429 ones count as rate limited.
// 4. The 429 answer's Retry-After header is not on the connect error, over either protocol.
func TestIsAttachRateLimited_ConnectClientErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		status int
		opts   []connect.ClientOption
		want   bool
	}{
		{"connect 429", http.StatusTooManyRequests, nil, true},
		{"grpc 429", http.StatusTooManyRequests, []connect.ClientOption{connect.WithGRPC()}, true},
		{"connect 503", http.StatusServiceUnavailable, nil, false},
		{"grpc 503", http.StatusServiceUnavailable, []connect.ClientOption{connect.WithGRPC()}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			httpClient := httpClientFunc(func(req *http.Request) (*http.Response, error) {
				if err := req.Body.Close(); err != nil {
					return nil, err
				}
				header := http.Header{"Content-Type": {"text/plain; charset=utf-8"}}
				if tc.status == http.StatusTooManyRequests {
					header.Set("Retry-After", "1")
				}
				return &http.Response{
					Status:     fmt.Sprintf("%d %s", tc.status, http.StatusText(tc.status)),
					StatusCode: tc.status,
					Proto:      "HTTP/2.0",
					ProtoMajor: 2,
					Header:     header,
					Body:       io.NopCloser(strings.NewReader("refused\n")),
					Request:    req,
				}, nil
			})
			client := rpcpbconnect.NewPeerAuthServiceClient(httpClient, attachQuietBaseURL, tc.opts...)

			_, err := client.Attach(context.Background(), connect.NewRequest(&rpcpb.AttachRequest{}))

			var ce *connect.Error
			require.ErrorAs(t, err, &ce)
			require.Equal(t, connect.CodeUnavailable, ce.Code())
			require.Empty(t, ce.Meta().Get("Retry-After"), "a bare answer's Retry-After does not reach the connect error")
			require.Equal(t, tc.want, isAttachRateLimited(err))
		})
	}
}
