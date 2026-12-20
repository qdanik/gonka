package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"time"
)

// The event types of GET /api/v1/events.
const (
	EventHello     = "hello"
	EventHeartbeat = "heartbeat"
	EventState     = "state"
	EventBackend   = "backend"
	EventPoW       = "pow"
)

const (
	eventsPath        = "/api/v1/events"
	eventStreamType   = "text/event-stream"
	lastEventIDHeader = "Last-Event-ID"
	eventsOp          = "events"
	eventLineLimit    = 64 << 10
)

// ErrNotEventStream is the cause of a body-phase failure when the answer is not text/event-stream, as when a proxy buffers or rewrites it.
var ErrNotEventStream = errors.New("response is not an event stream")

// ErrStreamUnavailable is returned by [Client.Events] when the transports carry no stream client.
var ErrStreamUnavailable = errors.New("no stream transport")

// Event is one server-sent event: the id to resume from, the type and the raw JSON payload.
type Event struct {
	ID   string
	Type string
	Data []byte
}

// HelloEvent is the payload of the first event of a stream: the boot of the ML node and its /state snapshot.
type HelloEvent struct {
	BootID string `json:"boot_id"`
	State  State  `json:"state"`
}

// BackendEvent is the payload of a vLLM backend flipping between healthy and not.
type BackendEvent struct {
	Port    int  `json:"port"`
	Healthy bool `json:"healthy"`
}

// Decode unmarshals the payload of the event into v.
func (e Event) Decode(v any) error {
	return json.Unmarshal(e.Data, v)
}

// EventReader reads the events of one stream connection. It is not safe for concurrent use.
type EventReader struct {
	body    io.Closer
	scanner *bufio.Scanner
	started time.Time
}

// Events opens GET /api/v1/events and resumes after lastEventID when it is not empty.
// The stream lives until ctx ends or [EventReader.Close] is called; the ML node answers 404 or 405 where it has no stream, which matches [ErrNotImplemented].
func (c *Client) Events(ctx context.Context, lastEventID string) (*EventReader, error) {
	started := time.Now()
	tracker := &phaseTracker{}
	fail := func(phase Phase, err error) error {
		return &PhaseError{Op: eventsOp, Phase: phase, After: time.Since(started), Err: err}
	}
	if c.transports.Stream == nil {
		return nil, fail(PhaseConnect, ErrStreamUnavailable)
	}
	requestURL, err := url.JoinPath(c.endpoint.ControlURL, eventsPath)
	if err != nil {
		return nil, fail(PhaseWrite, err)
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, tracker.trace()), http.MethodGet, requestURL, nil)
	if err != nil {
		return nil, fail(PhaseWrite, err)
	}
	req.Header.Set("Accept", eventStreamType)
	if lastEventID != "" {
		req.Header.Set(lastEventIDHeader, lastEventID)
	}
	resp, err := c.transports.Stream.Do(req)
	if err != nil {
		return nil, fail(tracker.failedPhase(), err)
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, statusBodyLimit))
		return nil, fail(PhaseStatus, &StatusError{Code: resp.StatusCode, Body: string(excerpt)})
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), eventStreamType) {
		_ = resp.Body.Close()
		return nil, fail(PhaseBody, fmt.Errorf("%w: content type %q", ErrNotEventStream, resp.Header.Get("Content-Type")))
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, eventLineLimit)
	return &EventReader{body: resp.Body, scanner: scanner, started: started}, nil
}

// Close ends the connection.
func (r *EventReader) Close() error { return r.body.Close() }

// Next blocks until the next event. Comment lines are skipped and a block without fields is not an event.
// The error is a [PhaseError] in the body phase; it wraps [io.EOF] when the ML node ended the stream.
func (r *EventReader) Next() (Event, error) {
	var event Event
	var data []string
	dataSize := 0
	hasFields := false
	for r.scanner.Scan() {
		line := r.scanner.Text()
		if line == "" {
			if !hasFields {
				continue
			}
			event.Data = []byte(strings.Join(data, "\n"))
			return event, nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "id":
			event.ID = value
		case "event":
			event.Type = value
		case "data":
			dataSize += len(value) + 1
			if dataSize > eventLineLimit {
				return Event{}, r.fail(fmt.Errorf("%w: event over %d bytes", ErrResponseTooLarge, eventLineLimit))
			}
			data = append(data, value)
		default:
			continue
		}
		hasFields = true
	}
	if err := r.scanner.Err(); err != nil {
		return Event{}, r.fail(err)
	}
	return Event{}, r.fail(io.EOF)
}

func (r *EventReader) fail(err error) error {
	return &PhaseError{Op: eventsOp, Phase: PhaseBody, After: time.Since(r.started), Err: err}
}
