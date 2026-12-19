package mlnodelink

import "sync"

// EventKind says what changed on a node.
type EventKind uint8

// Kinds of node event.
const (
	EventHealthChanged EventKind = iota
	EventModeChanged
	EventConverged
	EventActionFailed
	EventRestartHeld
	// EventValidationDrained means the outstanding validation jobs of a node reached zero.
	EventValidationDrained
	EventCapabilityChanged
)

// Event reports a change of one node together with its status after the change.
// The last event a subscriber reads for a node carries the newest status of that node.
type Event struct {
	Node   NodeID
	Kind   EventKind
	Status Status
}

// hub fans events out to subscribers without ever blocking the publisher.
// A subscriber queues every event until the queue holds its buffer; past that a new event replaces the queued one of its node and kind.
// Every queued event of that node then carries the new status.
type hub struct {
	mutex       sync.Mutex
	subscribers map[*subscriber]struct{}
	closed      bool
}

type subscriber struct {
	out    chan Event
	wake   chan struct{}
	done   chan struct{}
	finish sync.Once
	buffer int
	mutex  sync.Mutex
	queue  []Event
}

func newHub() *hub {
	return &hub{subscribers: map[*subscriber]struct{}{}}
}

func newSubscriber(buffer int) *subscriber {
	buffer = max(buffer, 1)
	return &subscriber{out: make(chan Event), wake: make(chan struct{}, 1), done: make(chan struct{}), buffer: buffer}
}

// subscribe returns a channel of events and a function that ends the subscription and closes the channel.
// On a closed hub the channel comes back closed.
func (h *hub) subscribe(buffer int) (<-chan Event, func()) {
	sub := newSubscriber(buffer)
	h.mutex.Lock()
	if h.closed {
		sub.end()
	} else {
		h.subscribers[sub] = struct{}{}
	}
	h.mutex.Unlock()

	go sub.pump()
	return sub.out, func() {
		h.mutex.Lock()
		delete(h.subscribers, sub)
		h.mutex.Unlock()
		sub.end()
	}
}

// closeAll ends every subscription, so no pump goroutine outlives the link.
func (h *hub) closeAll() {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.closed = true
	for sub := range h.subscribers {
		sub.end()
	}
	clear(h.subscribers)
}

func (h *hub) publish(event Event) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for sub := range h.subscribers {
		sub.offer(event)
	}
}

func (s *subscriber) offer(event Event) {
	s.mutex.Lock()
	if len(s.queue) >= s.buffer {
		for i := len(s.queue) - 1; i >= 0; i-- {
			if s.queue[i].Node == event.Node && s.queue[i].Kind == event.Kind {
				s.queue[i] = event
				for j := range s.queue {
					if s.queue[j].Node == event.Node {
						s.queue[j].Status = event.Status
					}
				}
				s.mutex.Unlock()
				return
			}
		}
	}
	s.queue = append(s.queue, event)
	s.mutex.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *subscriber) end() {
	s.finish.Do(func() { close(s.done) })
}

func (s *subscriber) next() (Event, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if len(s.queue) == 0 {
		return Event{}, false
	}
	event := s.queue[0]
	s.queue = s.queue[1:]
	return event, true
}

func (s *subscriber) pump() {
	defer close(s.out)
	for {
		event, found := s.next()
		if !found {
			select {
			case <-s.wake:
				continue
			case <-s.done:
				return
			}
		}
		select {
		case s.out <- event:
		case <-s.done:
			return
		}
	}
}
