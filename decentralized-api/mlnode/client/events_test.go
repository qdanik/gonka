package client_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"decentralized-api/mlnode/client"
	"decentralized-api/mlnode/mlnodetest"
)

const (
	eventsPath       = "/api/v1/events"
	streamFrames     = ": comment lines are skipped\n\nid: boot:0\nevent: hello\ndata: {\"boot_id\":\"boot\",\ndata: \"state\":{\"state\":\"INFERENCE\",\"event_stream\":1}}\n\nid: boot:1\nevent: heartbeat\ndata: {}\n\nid: boot:2\nevent: backend\ndata: {\"port\":8001,\"healthy\":false}\n\nid: boot:3\nevent: pow\ndata: {\"state\":\"INFERENCE\",\"poc_status\":\"GENERATING\"}\n\n"
	oversizedEvent   = 70 << 10
	frameLimitFiller = "x"
)

type eventsServer struct {
	*httptest.Server
	headers chan http.Header
}

func newEventsServer(t *testing.T, contentType string, status int, body string) *eventsServer {
	t.Helper()
	server := &eventsServer{headers: make(chan http.Header, 1)}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != eventsPath {
			http.NotFound(w, r)
			return
		}
		server.headers <- r.Header.Clone()
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return server
}

func eventsClient(server *eventsServer) *client.Client {
	return client.New(client.Endpoint{ControlURL: server.URL}, client.NewTransports())
}

// Test flow:
// 1. Serve a stream of a comment, hello, heartbeat, backend and pow events, one hello payload split over two data lines.
// 2. Open the stream with a Last-Event-ID and read every event.
// 3. Assert the request carried the id and the event stream accept header, the events came back with their ids, types and decodable payloads, and the end of the stream is a body-phase error wrapping io.EOF.
func TestEventsDecodesTheStreamAndSendsLastEventID(t *testing.T) {
	server := newEventsServer(t, "text/event-stream", http.StatusOK, streamFrames)

	reader, err := eventsClient(server).Events(context.Background(), "boot:9")
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	defer func() { _ = reader.Close() }()
	header := <-server.headers
	if header.Get("Last-Event-ID") != "boot:9" || header.Get("Accept") != "text/event-stream" {
		t.Fatalf("request headers = %v", header)
	}

	var types, ids []string
	var events []client.Event
	for {
		event, err := reader.Next()
		if err != nil {
			var phaseErr *client.PhaseError
			if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseBody || !errors.Is(err, io.EOF) {
				t.Fatalf("end of stream = %v, want a body-phase error wrapping io.EOF", err)
			}
			break
		}
		events = append(events, event)
		types = append(types, event.Type)
		ids = append(ids, event.ID)
	}

	if got, want := strings.Join(types, ","), "hello,heartbeat,backend,pow"; got != want {
		t.Fatalf("types = %s, want %s", got, want)
	}
	if got, want := strings.Join(ids, ","), "boot:0,boot:1,boot:2,boot:3"; got != want {
		t.Fatalf("ids = %s, want %s", got, want)
	}
	var hello client.HelloEvent
	if err := events[0].Decode(&hello); err != nil || hello.BootID != "boot" || hello.State.State != client.StateInference || hello.State.EventStreamVersion != 1 {
		t.Fatalf("hello = %+v, %v", hello, err)
	}
	var backend client.BackendEvent
	if err := events[2].Decode(&backend); err != nil || backend.Port != 8001 || backend.Healthy {
		t.Fatalf("backend = %+v, %v", backend, err)
	}
	var state client.State
	if err := events[3].Decode(&state); err != nil || state.PoCStatus != "GENERATING" {
		t.Fatalf("pow state = %+v, %v", state, err)
	}
}

// Test flow:
// 1. Open a stream with an empty Last-Event-ID.
// 2. Assert the request carries no Last-Event-ID header.
func TestEventsOmitsLastEventIDOnTheFirstConnection(t *testing.T) {
	server := newEventsServer(t, "text/event-stream", http.StatusOK, "")

	reader, err := eventsClient(server).Events(context.Background(), "")
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	defer func() { _ = reader.Close() }()

	if _, present := (<-server.headers)["Last-Event-Id"]; present {
		t.Fatal("first connection sent a Last-Event-ID header")
	}
}

// Test flow:
// 1. Open the stream against a server that answers 200 with HTML, as a proxy that rewrites the answer would, and against one that answers 404, as an older image does.
// 2. Assert the first is a body-phase ErrNotEventStream and the second a status-phase error that matches ErrNotImplemented.
func TestEventsRejectsAnswersThatAreNotAStream(t *testing.T) {
	var phaseErr *client.PhaseError

	_, err := eventsClient(newEventsServer(t, "text/html", http.StatusOK, "<html>")).Events(context.Background(), "")
	if !errors.Is(err, client.ErrNotEventStream) || !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseBody {
		t.Fatalf("html answer = %v, want a body-phase ErrNotEventStream", err)
	}

	_, err = eventsClient(newEventsServer(t, "text/plain", http.StatusNotFound, "no")).Events(context.Background(), "")
	if !errors.Is(err, client.ErrNotImplemented) || !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseStatus {
		t.Fatalf("404 answer = %v, want a status-phase ErrNotImplemented", err)
	}
}

// Test flow:
// 1. Serve one event whose data is longer than the limit the reader accepts.
// 2. Read it.
// 3. Assert Next fails with a body-phase size error instead of buffering without bound.
func TestEventsBoundsTheSizeOfAnEvent(t *testing.T) {
	oversized := "event: state\ndata: " + strings.Repeat(frameLimitFiller, oversizedEvent) + "\n\n"
	server := newEventsServer(t, "text/event-stream", http.StatusOK, oversized)
	reader, err := eventsClient(server).Events(context.Background(), "")
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	defer func() { _ = reader.Close() }()

	_, err = reader.Next()

	var phaseErr *client.PhaseError
	if !errors.As(err, &phaseErr) || phaseErr.Phase != client.PhaseBody || errors.Is(err, io.EOF) {
		t.Fatalf("Next = %v, want a body-phase size error", err)
	}
}

// Test flow:
// 1. Open the stream through transports that have no stream client.
// 2. Assert it fails with ErrStreamUnavailable and sends nothing.
func TestEventsNeedsAStreamTransport(t *testing.T) {
	server := newEventsServer(t, "text/event-stream", http.StatusOK, "")
	transports := client.NewTransports()
	transports.Stream = nil

	_, err := client.New(client.Endpoint{ControlURL: server.URL}, transports).Events(context.Background(), "")

	if !errors.Is(err, client.ErrStreamUnavailable) {
		t.Fatalf("Events = %v, want ErrStreamUnavailable", err)
	}
	select {
	case <-server.headers:
		t.Fatal("a request was sent")
	default:
	}
}

// Test flow:
// 1. Answer a state request with an event_stream field, and another without one, as an older image does.
// 2. Read both states.
// 3. Assert the field is decoded when present and is 0 when absent.
func TestStateDecodesEventStreamAndTreatsAbsenceAsZero(t *testing.T) {
	fake := mlnodetest.New()
	fake.Script(http.MethodGet, "http://advertising.test/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","event_stream":1}`})
	fake.Script(http.MethodGet, "http://old.test/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE"}`})

	advertising, err := client.New(client.Endpoint{ControlURL: "http://advertising.test"}, fake.Transports()).State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	old, err := client.New(client.Endpoint{ControlURL: "http://old.test"}, fake.Transports()).State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}

	if advertising.EventStreamVersion != 1 || old.EventStreamVersion != 0 {
		t.Errorf("event_stream = %d and %d, want 1 and 0", advertising.EventStreamVersion, old.EventStreamVersion)
	}
}
