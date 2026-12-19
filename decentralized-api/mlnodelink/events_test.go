package mlnodelink

import (
	"testing"
	"testing/synctest"
)

// Test flow:
// 1. Offer three events of one node and one of another to a subscriber with a buffer of 1, without draining it.
// 2. Drain the queue.
// 3. Assert the slow subscriber keeps the latest event of the first node and the second node's event.
func TestSlowSubscriberKeepsTheLatestEventPerNode(t *testing.T) {
	sub := newSubscriber(1)
	sub.offer(Event{Node: "a", Status: Status{Revision: 1}})
	sub.offer(Event{Node: "a", Status: Status{Revision: 2}})
	sub.offer(Event{Node: "b", Status: Status{Revision: 3}})
	sub.offer(Event{Node: "a", Status: Status{Revision: 4}})

	var got []Event
	for event, found := sub.next(); found; event, found = sub.next() {
		got = append(got, event)
	}

	if len(got) != 2 || got[0].Node != "a" || got[0].Status.Revision != 4 || got[1].Node != "b" {
		t.Fatalf("delivered %+v", got)
	}
}

// Test flow:
// 1. Offer three events of one node of different kinds to a subscriber whose buffer is not exceeded.
// 2. Drain the queue.
// 3. Assert every event arrives, in order.
func TestSubscriberWithRoomKeepsEveryEventInOrder(t *testing.T) {
	sub := newSubscriber(8)
	kinds := []EventKind{EventHealthChanged, EventRestartHeld, EventValidationDrained}
	for _, kind := range kinds {
		sub.offer(Event{Node: "a", Kind: kind})
	}

	for i, want := range kinds {
		event, found := sub.next()
		if !found || event.Kind != want {
			t.Fatalf("event %d = %+v, found %v; want kind %v", i, event, found, want)
		}
	}
}

// Test flow:
// 1. Subscribe, cancel, and read the channel.
// 2. Assert the channel is closed and publishing afterwards does not block.
func TestCancelledSubscriptionClosesItsChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := newHub()
		out, cancel := events.subscribe(4)

		cancel()
		synctest.Wait()
		events.publish(Event{Node: "a"})

		if _, open := <-out; open {
			t.Fatal("channel still open after cancel")
		}
	})
}

// Test flow:
// 1. Offer a drained event and then a health change of the same node to a subscriber with a buffer of 1.
// 2. Drain the queue.
// 3. Assert both arrive: a newer event of another kind does not replace the drained notice.
func TestSlowSubscriberKeepsEachKindOfEventPerNode(t *testing.T) {
	sub := newSubscriber(1)
	sub.offer(Event{Node: "a", Kind: EventValidationDrained})
	sub.offer(Event{Node: "a", Kind: EventHealthChanged})

	var kinds []EventKind
	for event, found := sub.next(); found; event, found = sub.next() {
		kinds = append(kinds, event.Kind)
	}

	if len(kinds) != 2 || kinds[0] != EventValidationDrained || kinds[1] != EventHealthChanged {
		t.Fatalf("delivered kinds %v, want drained then health changed", kinds)
	}
}

// Test flow:
// 1. Subscribe, close the hub, and subscribe again.
// 2. Assert both channels end, so no subscriber goroutine outlives the link.
func TestClosingTheHubEndsEverySubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := newHub()
		early, _ := events.subscribe(4)

		events.closeAll()
		late, _ := events.subscribe(4)
		synctest.Wait()

		if _, open := <-early; open {
			t.Error("channel of an existing subscription still open")
		}
		if _, open := <-late; open {
			t.Error("channel of a subscription made after close still open")
		}
	})
}

// Test flow:
// 1. Offer three events of one kind and node to a subscriber with a buffer of 2, so the third arrives with the queue full of its duplicates.
// 2. Drain the queue.
// 3. Assert the newest of the duplicates is delivered last.
func TestSlowSubscriberReceivesTheNewestDuplicateLast(t *testing.T) {
	sub := newSubscriber(2)
	for revision := uint64(1); revision <= 3; revision++ {
		sub.offer(Event{Node: "a", Kind: EventHealthChanged, Status: Status{Revision: revision}})
	}

	var last Event
	for event, found := sub.next(); found; event, found = sub.next() {
		last = event
	}

	if last.Status.Revision != 3 {
		t.Fatalf("last delivered revision %d, want 3", last.Status.Revision)
	}
}

// Test flow:
// 1. Offer a health change, a mode change and another health change of one node to a subscriber with a buffer of 2, so the third replaces the first.
// 2. Drain the queue.
// 3. Assert the last delivered event carries the newest status of the node, whatever its kind.
func TestSlowSubscriberEndsOnTheNewestStatusAcrossKinds(t *testing.T) {
	sub := newSubscriber(2)
	sub.offer(Event{Node: "a", Kind: EventHealthChanged, Status: Status{Revision: 1}})
	sub.offer(Event{Node: "a", Kind: EventModeChanged, Status: Status{Revision: 2}})
	sub.offer(Event{Node: "a", Kind: EventHealthChanged, Status: Status{Revision: 3}})

	var last Event
	for event, found := sub.next(); found; event, found = sub.next() {
		last = event
	}

	if last.Status.Revision != 3 {
		t.Fatalf("last delivered revision %d, want 3", last.Status.Revision)
	}
}

// Test flow:
// 1. Subscribe with a buffer of 2 and publish five events of one node and kind, letting the subscriber's goroutine run after each.
// 2. Read until the channel is empty.
// 3. Assert three events arrive, the last one being the fifth: coalescing starts once the queue holds the buffer.
func TestSubscriberCoalescesOncePastItsBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := newHub()
		out, cancel := events.subscribe(2)
		defer cancel()
		for revision := uint64(1); revision <= 5; revision++ {
			events.publish(Event{Node: "a", Kind: EventHealthChanged, Status: Status{Revision: revision}})
			synctest.Wait()
		}

		var got []uint64
		for done := false; !done; {
			select {
			case event := <-out:
				got = append(got, event.Status.Revision)
				synctest.Wait()
			default:
				done = true
			}
		}

		if len(got) != 3 || got[2] != 5 {
			t.Fatalf("delivered revisions %v, want three ending with 5", got)
		}
	})
}
