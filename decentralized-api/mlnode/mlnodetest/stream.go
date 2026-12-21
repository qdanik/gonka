package mlnodetest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"decentralized-api/mlnode/client"
)

// The ways a fake stream connection ends, as the reader sees them.
var (
	ErrNoConnection = errors.New("no open stream connection")
	ErrReset        = errors.New("connection reset by peer")
)

const (
	streamContentType  = "text/event-stream"
	streamFrameBuffer  = 64
	lastEventIDHeader  = "Last-Event-ID"
	frameFormat        = "id: %s\nevent: %s\ndata: %s\n\n"
	helloPayloadFormat = `{"boot_id":%q,"state":%s}`
	helloIDFormat      = "%s:0"
)

// Stream is a fake GET /api/v1/events endpoint; every request to it opens a new connection that ends the previous one.
type Stream struct {
	mutex        sync.Mutex
	current      *streamConnection
	connections  int
	lastEventIDs []string
}

type streamConnection struct {
	frames chan string
	ended  chan struct{}
	once   sync.Once
	err    error
}

// Stream registers a stream for the events URL of rawURL and returns it; the scheme is ignored, as in [Fake.Script].
func (f *Fake) Stream(rawURL string) *Stream {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	stream := &Stream{}
	f.streams[routeKey(http.MethodGet, rawURL)] = stream
	return stream
}

func (s *Stream) open(lastEventID string) *streamConnection {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.current != nil {
		s.current.end(io.EOF)
	}
	s.current = &streamConnection{frames: make(chan string, streamFrameBuffer), ended: make(chan struct{})}
	s.connections++
	s.lastEventIDs = append(s.lastEventIDs, lastEventID)
	return s.current
}

func (c *streamConnection) end(err error) {
	c.once.Do(func() {
		c.err = err
		close(c.ended)
	})
}

// Send writes one event to the open connection; it fails when no connection is open.
func (s *Stream) Send(id, eventType, data string) error {
	s.mutex.Lock()
	connection := s.current
	s.mutex.Unlock()
	if connection == nil {
		return ErrNoConnection
	}
	select {
	case <-connection.ended:
		return ErrNoConnection
	default:
	}
	select {
	case <-connection.ended:
		return ErrNoConnection
	case connection.frames <- fmt.Sprintf(frameFormat, id, eventType, data):
		return nil
	}
}

// Hello sends the first event of a boot with the given /state snapshot as JSON.
func (s *Stream) Hello(bootID, stateJSON string) error {
	return s.Send(fmt.Sprintf(helloIDFormat, bootID), client.EventHello, fmt.Sprintf(helloPayloadFormat, bootID, stateJSON))
}

// Reset ends the open connection with a read error, as a dropped TCP connection does.
func (s *Stream) Reset() { s.endCurrent(ErrReset) }

// Close ends the open connection cleanly.
func (s *Stream) Close() { s.endCurrent(io.EOF) }

func (s *Stream) endCurrent(err error) {
	s.mutex.Lock()
	connection := s.current
	s.mutex.Unlock()
	if connection != nil {
		connection.end(err)
	}
}

// Connections returns how many connections were opened.
func (s *Stream) Connections() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.connections
}

// LastEventIDs returns the Last-Event-ID header of each connection, in order; empty when the request carried none.
func (s *Stream) LastEventIDs() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]string(nil), s.lastEventIDs...)
}

func (s *Stream) respond(req *http.Request) *http.Response {
	connection := s.open(req.Header.Get(lastEventIDHeader))
	body := &streamBody{ctx: req.Context(), connection: connection}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     http.StatusText(http.StatusOK),
		Header:     http.Header{"Content-Type": []string{streamContentType}},
		Body:       body,
		Request:    req,
	}
}

type streamBody struct {
	ctx        context.Context
	connection *streamConnection
	pending    string
}

func (b *streamBody) Read(p []byte) (int, error) {
	if len(b.pending) == 0 {
		select {
		case frame := <-b.connection.frames:
			b.pending = frame
		case <-b.connection.ended:
			select {
			case frame := <-b.connection.frames:
				b.pending = frame
			default:
				return 0, b.connection.err
			}
		case <-b.ctx.Done():
			return 0, context.Cause(b.ctx)
		}
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

func (b *streamBody) Close() error {
	b.connection.end(io.EOF)
	return nil
}
