package client

import (
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"
)

const (
	// DialTimeout bounds connection setup; the default transport waits up to 30 s.
	DialTimeout = 2 * time.Second
	// ProbeIdleConnTimeout stays below nginx's default 75 s keep-alive so a probe never reuses a connection the far side dropped.
	ProbeIdleConnTimeout = 30 * time.Second
	// ActionIdleConnTimeout is Go's default idle timeout, kept for the action transport.
	ActionIdleConnTimeout = 90 * time.Second

	maxIdleConnsPerHost = 4
)

// Transports holds the HTTP clients a [Client] uses. Probes and actions use separate connection pools so a hung action cannot starve probes.
// No client sets a timeout: every call takes its deadline from its context.
// Stream carries the long-lived event stream on its own pool; the link opens no stream when it is nil.
type Transports struct {
	Probe  *http.Client
	Action *http.Client
	Stream *http.Client
}

// NewTransports returns transports with the dial and idle timeouts above.
func NewTransports() *Transports {
	return &Transports{
		Probe:  &http.Client{Transport: newTransport(ProbeIdleConnTimeout)},
		Action: &http.Client{Transport: newTransport(ActionIdleConnTimeout)},
		Stream: &http.Client{Transport: newTransport(ProbeIdleConnTimeout)},
	}
}

func newTransport(idleConnTimeout time.Duration) *http.Transport {
	return &http.Transport{
		DialContext:         (&net.Dialer{Timeout: DialTimeout}).DialContext,
		MaxIdleConnsPerHost: maxIdleConnsPerHost,
		IdleConnTimeout:     idleConnTimeout,
	}
}

type stage int

const (
	stageStart stage = iota
	stageDNS
	stageConnect
	stageWrite
	stageFirstByte
	stageResponse
)

// phaseTracker records how far one request got, from httptrace events.
type phaseTracker struct {
	mutex sync.Mutex
	stage stage
}

func (t *phaseTracker) reach(s stage) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	if s > t.stage {
		t.stage = s
	}
}

func (t *phaseTracker) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		DNSStart:             func(httptrace.DNSStartInfo) { t.reach(stageDNS) },
		ConnectStart:         func(string, string) { t.reach(stageConnect) },
		GotConn:              func(httptrace.GotConnInfo) { t.reach(stageWrite) },
		WroteRequest:         func(httptrace.WroteRequestInfo) { t.reach(stageFirstByte) },
		GotFirstResponseByte: func() { t.reach(stageResponse) },
	}
}

// failedPhase names the phase a transport-level failure happened in.
func (t *phaseTracker) failedPhase() Phase {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	switch t.stage {
	case stageDNS:
		return PhaseDNS
	case stageStart, stageConnect:
		return PhaseConnect
	case stageWrite:
		return PhaseWrite
	case stageFirstByte:
		return PhaseFirstByte
	default:
		return PhaseBody
	}
}
