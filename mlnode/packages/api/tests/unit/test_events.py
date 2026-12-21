"""Tests for the event bus behind GET /api/v1/events: ring, replay, framing and the stream generator."""

import asyncio
import json

import pytest

from api import events
from api.events import (
    EVENT_BACKEND,
    EVENT_HEARTBEAT,
    EVENT_HELLO,
    EVENT_POW,
    EVENT_STATE,
    MAX_SUBSCRIBERS,
    RING_SIZE,
    SUBSCRIBER_QUEUE_SIZE,
    EventBus,
    TooManySubscribers,
    format_sse,
    open_event_stream,
    state_event_type,
    stream_events,
)

NO_WAIT = 0


def parse_frame(frame: str) -> dict:
    fields = dict(line.split(": ", 1) for line in frame.strip().split("\n"))
    fields["data"] = json.loads(fields["data"])
    return fields


async def snapshot() -> dict:
    return {"state": "INFERENCE"}


def test_format_sse_writes_id_event_and_one_data_line():
    frame = format_sse("boot:7", EVENT_BACKEND, {"port": 8001, "healthy": False})

    assert frame == 'id: boot:7\nevent: backend\ndata: {"port":8001,"healthy":false}\n\n'


def test_publish_numbers_events_from_one_and_keeps_only_the_ring():
    bus = EventBus()

    for index in range(RING_SIZE + 5):
        bus.publish(EVENT_STATE, {"n": index})

    assert bus.seq == RING_SIZE + 5
    assert bus.replay_after(bus.event_id(0)) is None
    oldest_kept = 5
    replayed = bus.replay_after(bus.event_id(oldest_kept))
    assert [event.seq for event in replayed] == list(range(oldest_kept + 1, RING_SIZE + 6))


def test_replay_returns_what_was_missed_in_order():
    bus = EventBus()
    bus.publish(EVENT_STATE, {"n": 1})
    bus.publish(EVENT_BACKEND, {"n": 2})
    bus.publish(EVENT_POW, {"n": 3})

    replayed = bus.replay_after(bus.event_id(1))

    assert [(event.seq, event.type) for event in replayed] == [(2, EVENT_BACKEND), (3, EVENT_POW)]
    assert bus.replay_after(bus.event_id(3)) == []


@pytest.mark.parametrize(
    "last_event_id",
    [None, "", "garbage", "other-boot:1", "{boot}:", "{boot}:abc", "{boot}:-1", "{boot}:²", "{boot}:99"],
)
def test_replay_asks_for_a_fresh_hello_when_the_id_does_not_fit(last_event_id):
    bus = EventBus()
    bus.publish(EVENT_STATE, {})
    if last_event_id:
        last_event_id = last_event_id.format(boot=bus.boot_id)

    assert bus.replay_after(last_event_id) is None


def test_a_new_bus_has_a_new_boot_id():
    assert EventBus().boot_id != EventBus().boot_id


@pytest.mark.asyncio
async def test_a_subscriber_that_does_not_read_is_dropped():
    bus = EventBus()
    slow = bus.subscribe()

    for index in range(SUBSCRIBER_QUEUE_SIZE + 1):
        bus.publish(EVENT_STATE, {"n": index})

    assert slow.queue.qsize() == 1
    assert slow.queue.get_nowait() is None
    healthy = bus.subscribe()
    bus.publish(EVENT_STATE, {})
    assert healthy.queue.qsize() == 1


@pytest.mark.asyncio
async def test_subscribing_beyond_the_limit_is_refused():
    bus = EventBus()
    for _ in range(MAX_SUBSCRIBERS):
        bus.subscribe()

    assert bus.is_full()
    with pytest.raises(TooManySubscribers):
        bus.subscribe()


@pytest.mark.asyncio
async def test_new_client_gets_hello_with_boot_id_snapshot_and_current_seq():
    bus = EventBus()
    bus.publish(EVENT_STATE, {})
    stream = stream_events(bus, bus.subscribe(), None, snapshot)

    hello = parse_frame(await anext(stream))
    bus.close()

    assert hello["event"] == EVENT_HELLO
    assert hello["id"] == f"{bus.boot_id}:1"
    assert hello["data"] == {"boot_id": bus.boot_id, "state": {"state": "INFERENCE"}}
    assert [frame async for frame in stream] == []


@pytest.mark.asyncio
async def test_reconnect_with_the_same_boot_replays_without_hello():
    bus = EventBus()
    bus.publish(EVENT_STATE, {"n": 1})
    bus.publish(EVENT_BACKEND, {"n": 2})
    bus.publish(EVENT_POW, {"n": 3})
    bus.close()

    frames = [parse_frame(frame) async for frame in stream_events(bus, bus.subscribe(), bus.event_id(1), snapshot)]

    assert [(frame["id"], frame["event"]) for frame in frames] == [
        (f"{bus.boot_id}:2", EVENT_BACKEND),
        (f"{bus.boot_id}:3", EVENT_POW),
    ]


@pytest.mark.asyncio
async def test_reconnect_with_a_foreign_boot_gets_a_fresh_hello():
    bus = EventBus()
    bus.publish(EVENT_STATE, {})
    bus.close()

    frames = [parse_frame(frame) async for frame in stream_events(bus, bus.subscribe(), "old-boot:5", snapshot)]

    assert [frame["event"] for frame in frames] == [EVENT_HELLO]
    assert frames[0]["data"]["boot_id"] == bus.boot_id


@pytest.mark.asyncio
async def test_a_quiet_stream_sends_a_heartbeat_with_the_last_sent_seq():
    bus = EventBus()
    bus.publish(EVENT_STATE, {})
    bus.publish(EVENT_STATE, {})
    stream = stream_events(bus, bus.subscribe(), bus.event_id(1), snapshot, heartbeat_interval=NO_WAIT)
    replayed = parse_frame(await anext(stream))

    bus._subscribers.clear()
    bus.publish(EVENT_STATE, {})
    heartbeat = parse_frame(await anext(stream))

    assert replayed["id"] == f"{bus.boot_id}:2"
    assert (heartbeat["event"], heartbeat["id"]) == (EVENT_HEARTBEAT, f"{bus.boot_id}:2")
    await stream.aclose()


# Test flow:
# 1. Open MAX_SUBSCRIBERS + 1 streams on one bus at once.
# 2. Collect what each open returned.
# 3. Assert exactly one open was refused with TooManySubscribers and the bus holds exactly MAX_SUBSCRIBERS subscribers.
@pytest.mark.asyncio
async def test_concurrent_opens_over_the_cap_refuse_exactly_the_surplus():
    bus = EventBus()

    async def open_one():
        await asyncio.sleep(NO_WAIT)
        return open_event_stream(bus, None, snapshot)

    results = await asyncio.gather(*(open_one() for _ in range(MAX_SUBSCRIBERS + 1)), return_exceptions=True)

    refused = [result for result in results if isinstance(result, TooManySubscribers)]
    assert len(refused) == 1
    assert len(bus._subscribers) == MAX_SUBSCRIBERS


# Test flow:
# 1. Open a stream response and call it with a send that fails before the first byte, as a client that left does.
# 2. Let the failure propagate.
# 3. Assert the subscriber is released although the generator never started.
@pytest.mark.asyncio
async def test_a_response_whose_send_fails_before_the_start_releases_its_subscriber():
    bus = EventBus()
    response = open_event_stream(bus, None, snapshot)
    assert len(bus._subscribers) == 1

    async def receive():
        return {"type": "http.disconnect"}

    async def send(message):
        raise RuntimeError("client gone")

    with pytest.raises(RuntimeError):
        await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)

    assert not bus._subscribers


# Test flow:
# 1. Open a stream response on a closed bus and run it to its end.
# 2. Collect the frames sent.
# 3. Assert the hello was sent and the subscriber was released.
@pytest.mark.asyncio
async def test_a_response_that_runs_to_its_end_sends_the_hello_and_releases_its_subscriber():
    bus = EventBus()
    response = open_event_stream(bus, None, snapshot)
    bus.close()
    sent = []

    async def receive():
        await asyncio.Event().wait()

    async def send(message):
        sent.append(message)

    await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)

    body = b"".join(message.get("body", b"") for message in sent)
    assert parse_frame(body.decode())["event"] == EVENT_HELLO
    assert not bus._subscribers


# Test flow:
# 1. Start a stream, read its hello, then publish an event and read it as a live frame.
# 2. Read the next frame on a quiet stream.
# 3. Assert the live frame follows the hello and the stream keeps its subscriber until the response releases it.
@pytest.mark.asyncio
async def test_live_events_follow_the_hello():
    bus = EventBus()
    stream = stream_events(bus, bus.subscribe(), None, snapshot)
    await anext(stream)

    bus.publish(EVENT_BACKEND, {"port": 8001, "healthy": True})
    live = parse_frame(await anext(stream))

    assert (live["event"], live["id"]) == (EVENT_BACKEND, f"{bus.boot_id}:1")
    assert len(bus._subscribers) == 1
    await stream.aclose()


@pytest.mark.asyncio
async def test_an_event_published_while_the_hello_snapshot_was_built_is_not_lost():
    bus = EventBus()

    async def slow_snapshot() -> dict:
        bus.publish(EVENT_BACKEND, {"port": 8001, "healthy": False})
        return {"state": "INFERENCE"}

    stream = stream_events(bus, bus.subscribe(), None, slow_snapshot)

    hello = parse_frame(await anext(stream))
    after = parse_frame(await anext(stream))

    assert hello["id"] == f"{bus.boot_id}:0"
    assert (after["event"], after["id"]) == (EVENT_BACKEND, f"{bus.boot_id}:1")
    await stream.aclose()


@pytest.mark.asyncio
async def test_a_queued_event_already_in_the_replay_is_not_sent_twice():
    bus = EventBus()
    bus.publish(EVENT_STATE, {"n": 1})
    stream = stream_events(bus, bus.subscribe(), bus.event_id(0), snapshot, heartbeat_interval=NO_WAIT)

    first = parse_frame(await anext(stream))
    heartbeat = parse_frame(await anext(stream))

    assert first["id"] == f"{bus.boot_id}:1"
    assert heartbeat["event"] == EVENT_HEARTBEAT
    await stream.aclose()


def test_a_change_of_only_the_poc_status_is_a_pow_event():
    previous = {"state": "INFERENCE", "poc_status": "IDLE", "loaded_model": "m"}

    assert state_event_type(previous, {**previous, "poc_status": "GENERATING"}) == EVENT_POW
    assert state_event_type(previous, {**previous, "loaded_model": "n"}) == EVENT_STATE
    assert state_event_type(previous, {**previous, "poc_status": "GENERATING", "state": "STOPPED"}) == EVENT_STATE


def test_the_module_advertises_stream_version_one():
    assert events.EVENT_STREAM_VERSION == 1
