// Package mlnodeapi is the HTTP client for the ML node's control and serving APIs; every failure is a [PhaseError] naming the phase the exchange stalled in.
// Its PoC wire types alias those of mlnodeclient; the state, inference-up and models bodies are copies that TestWireFormatMatchesMlnodeclient checks.
//
// See proposals/mlnode-link/README.md.
package mlnodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"time"
)

const statusBodyLimit = 4 << 10

// The largest decoded body is vLLM /v1/models at about 0.5 KiB per model card, so 64 KiB holds over a hundred cards.
const responseBodyLimit = 64 << 10

// Endpoint is where one ML node listens.
type Endpoint struct {
	ControlURL string
	ServingURL string
}

// Client talks to one ML node.
type Client struct {
	endpoint   Endpoint
	transports *Transports
}

// New returns a client for the node at ep that sends its requests through t.
func New(ep Endpoint, t *Transports) *Client {
	return &Client{endpoint: ep, transports: t}
}

type request struct {
	op      string
	client  *http.Client
	method  string
	baseURL string
	path    string
	payload any
	result  any
}

func (c *Client) probe(op, baseURL, path string) request {
	return request{op: op, client: c.transports.Probe, method: http.MethodGet, baseURL: baseURL, path: path}
}

func (c *Client) action(op, path string, payload any) request {
	return request{op: op, client: c.transports.Action, method: http.MethodPost, baseURL: c.endpoint.ControlURL, path: path, payload: payload}
}

func (c *Client) do(ctx context.Context, r request) error {
	started := time.Now()
	tracker := &phaseTracker{}
	fail := func(phase Phase, err error) error {
		return &PhaseError{Op: r.op, Phase: phase, After: time.Since(started), Err: err}
	}

	// Errors before sending report the write phase, so every error stays a PhaseError.
	requestURL, err := url.JoinPath(r.baseURL, r.path)
	if err != nil {
		return fail(PhaseWrite, err)
	}
	var body io.Reader
	if r.payload != nil {
		encoded, err := json.Marshal(r.payload)
		if err != nil {
			return fail(PhaseWrite, err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, tracker.trace()), r.method, requestURL, body)
	if err != nil {
		return fail(PhaseWrite, err)
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return fail(tracker.failedPhase(), err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, statusBodyLimit))
		return fail(PhaseStatus, &StatusError{Code: resp.StatusCode, Body: string(excerpt)})
	}
	if r.result == nil {
		return nil
	}
	encoded, err := io.ReadAll(io.LimitReader(resp.Body, responseBodyLimit+1))
	if err != nil {
		return fail(PhaseBody, fmt.Errorf("read response: %w", err))
	}
	if len(encoded) > responseBodyLimit {
		return fail(PhaseBody, fmt.Errorf("%w: over %d bytes", ErrResponseTooLarge, responseBodyLimit))
	}
	if err := json.Unmarshal(encoded, r.result); err != nil {
		return fail(PhaseBody, fmt.Errorf("decode response: %w", err))
	}
	return nil
}
