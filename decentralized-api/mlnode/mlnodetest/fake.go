// Package mlnodetest is an in-memory ML node for tests: an [http.RoundTripper] with scripted answers, refused connections and hangs.
// It fires the same httptrace events as a real transport, so phase errors can be tested without sockets.
package mlnodetest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"

	"decentralized-api/mlnode/client"
)

// ErrRefused is what a refused connection returns.
var ErrRefused = errors.New("connection refused")

// Reply is one scripted answer. The zero value is an empty 200.
type Reply struct {
	Status int
	Body   string
	// Refuse fails the connection attempt.
	Refuse bool
	// Hang accepts the request and never answers until the request context ends.
	Hang bool
}

// Request is one request the fake received.
type Request struct {
	Method string
	Host   string
	Path   string
	Body   string
}

// Fake is a scripted ML node. Unscripted requests get a 404.
type Fake struct {
	mutex    sync.Mutex
	replies  map[string]Reply
	streams  map[string]*Stream
	requests []Request
}

// New returns a fake with no scripted answers.
func New() *Fake {
	return &Fake{replies: map[string]Reply{}, streams: map[string]*Stream{}}
}

func routeKey(method, rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return method + " " + rawURL
	}
	return requestKey(method, parsed.Host, parsed.Path)
}

func requestKey(method, host, path string) string {
	return method + " " + host + path
}

// Script sets the answer for method and rawURL (host and path; the scheme is ignored), replacing an earlier one.
func (f *Fake) Script(method, rawURL string, reply Reply) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.replies[routeKey(method, rawURL)] = reply
}

// Transports returns transports that send probes, actions and streams to the fake.
func (f *Fake) Transports() *client.Transports {
	return &client.Transports{
		Probe:  &http.Client{Transport: f},
		Action: &http.Client{Transport: f},
		Stream: &http.Client{Transport: f},
	}
}

// Requests returns the requests received so far, oldest first.
func (f *Fake) Requests() []Request {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return append([]Request(nil), f.requests...)
}

// Count returns how many requests with method and rawURL were received.
func (f *Fake) Count(method, rawURL string) int {
	key := routeKey(method, rawURL)
	count := 0
	for _, received := range f.Requests() {
		if requestKey(received.Method, received.Host, received.Path) == key {
			count++
		}
	}
	return count
}

// RoundTrip implements [http.RoundTripper].
func (f *Fake) RoundTrip(req *http.Request) (*http.Response, error) {
	body := ""
	if req.Body != nil {
		raw, _ := io.ReadAll(req.Body)
		_ = req.Body.Close()
		body = string(raw)
	}
	f.mutex.Lock()
	f.requests = append(f.requests, Request{Method: req.Method, Host: req.URL.Host, Path: req.URL.Path, Body: body})
	key := requestKey(req.Method, req.URL.Host, req.URL.Path)
	reply, scripted := f.replies[key]
	stream := f.streams[key]
	f.mutex.Unlock()

	trace := httptrace.ContextClientTrace(req.Context())
	if trace == nil {
		trace = &httptrace.ClientTrace{}
	}
	if trace.ConnectStart != nil {
		trace.ConnectStart("tcp", req.URL.Host)
	}
	if reply.Refuse {
		return nil, ErrRefused
	}
	if trace.GotConn != nil {
		trace.GotConn(httptrace.GotConnInfo{})
	}
	if trace.WroteRequest != nil {
		trace.WroteRequest(httptrace.WroteRequestInfo{})
	}
	if stream != nil {
		if trace.GotFirstResponseByte != nil {
			trace.GotFirstResponseByte()
		}
		return stream.respond(req), nil
	}
	if reply.Hang {
		<-req.Context().Done()
		return nil, context.Cause(req.Context())
	}
	if trace.GotFirstResponseByte != nil {
		trace.GotFirstResponseByte()
	}

	status := reply.Status
	if !scripted {
		status = http.StatusNotFound
	} else if status == 0 {
		status = http.StatusOK
	}
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader([]byte(reply.Body))),
		Request:    req,
	}, nil
}
