"""Event bus behind GET /api/v1/events.

Events carry the id `<boot_id>:<seq>`; the bus keeps the last RING_SIZE of them so a reconnecting client can replay what it missed. See proposals/mlnode-link/README.md#event-stream for the wire protocol and the client side.
"""
import asyncio
import json
import signal
import threading
import uuid
from collections import deque
from dataclasses import dataclass
from typing import AsyncIterator, Awaitable, Callable, Deque, Optional, Set

from fastapi.responses import StreamingResponse

from common.logger import create_logger

logger = create_logger(__name__)

EVENT_STREAM_VERSION = 1
HEARTBEAT_INTERVAL = 2.0
RING_SIZE = 64
SUBSCRIBER_QUEUE_SIZE = 32
MAX_SUBSCRIBERS = 16

EVENT_HELLO = "hello"
EVENT_HEARTBEAT = "heartbeat"
EVENT_STATE = "state"
EVENT_BACKEND = "backend"
EVENT_POW = "pow"

ID_SEPARATOR = ":"
LAST_EVENT_ID_HEADER = "last-event-id"
SSE_MEDIA_TYPE = "text/event-stream"
SSE_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}


@dataclass(frozen=True)
class Event:
    seq: int
    type: str
    data: dict


class Subscriber:
    """One connected stream; the queue is bounded, so a reader that stops reading is dropped."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=SUBSCRIBER_QUEUE_SIZE)


class TooManySubscribers(Exception):
    pass


class EventBus:
    def __init__(self) -> None:
        self.boot_id = uuid.uuid4().hex
        self._seq = 0
        self._ring: Deque[Event] = deque(maxlen=RING_SIZE)
        self._subscribers: Set[Subscriber] = set()
        self._closed = False

    @property
    def seq(self) -> int:
        return self._seq

    def event_id(self, seq: int) -> str:
        return f"{self.boot_id}{ID_SEPARATOR}{seq}"

    def publish(self, event_type: str, data: dict) -> Event:
        self._seq += 1
        event = Event(self._seq, event_type, data)
        self._ring.append(event)
        for subscriber in list(self._subscribers):
            try:
                subscriber.queue.put_nowait(event)
            except asyncio.QueueFull:
                logger.warning("event stream subscriber is too slow, dropping it")
                self._end(subscriber)
        return event

    def is_full(self) -> bool:
        return len(self._subscribers) >= MAX_SUBSCRIBERS

    def subscribe(self) -> Subscriber:
        if self.is_full():
            raise TooManySubscribers()
        subscriber = Subscriber()
        if self._closed:
            subscriber.queue.put_nowait(None)
        else:
            self._subscribers.add(subscriber)
        return subscriber

    def unsubscribe(self, subscriber: Subscriber) -> None:
        self._subscribers.discard(subscriber)

    def replay_after(self, last_event_id: Optional[str]) -> Optional[list]:
        """Events published after last_event_id, or None when the client needs a fresh hello: another boot, an id that does not parse, or a sequence the ring no longer holds."""
        boot_id, separator, raw_seq = (last_event_id or "").partition(ID_SEPARATOR)
        if not separator or boot_id != self.boot_id or not (raw_seq.isascii() and raw_seq.isdigit()):
            return None
        last_seq = int(raw_seq)
        if last_seq > self._seq:
            return None
        missed = [event for event in self._ring if event.seq > last_seq]
        if missed and missed[0].seq != last_seq + 1:
            return None
        return missed

    def close(self) -> None:
        self._closed = True
        for subscriber in list(self._subscribers):
            self._end(subscriber)

    def _end(self, subscriber: Subscriber) -> None:
        self._subscribers.discard(subscriber)
        while not subscriber.queue.empty():
            subscriber.queue.get_nowait()
        subscriber.queue.put_nowait(None)


def state_event_type(previous: dict, current: dict) -> str:
    """`pow` when only the PoC status changed between two state snapshots, `state` for any other change."""
    changed = {key for key in current if current[key] != previous.get(key)}
    return EVENT_POW if changed == {"poc_status"} else EVENT_STATE


def format_sse(event_id: str, event_type: str, data: dict) -> str:
    return f"id: {event_id}\nevent: {event_type}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


async def stream_events(
    bus: EventBus,
    subscriber: Subscriber,
    last_event_id: Optional[str],
    snapshot: Callable[[], Awaitable[dict]],
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
) -> AsyncIterator[str]:
    """Yields SSE frames: a replay of what the client missed, or a hello with the snapshot, then live events and a heartbeat after each quiet heartbeat_interval.

    The subscriber was taken before the replay, so nothing published during the replay or the snapshot is lost; queued events already covered by the replay are skipped. Releasing the subscriber is the job of [EventStreamResponse].
    """
    replay = bus.replay_after(last_event_id)
    if replay is None:
        sent_seq = bus.seq
        hello = {"boot_id": bus.boot_id, "state": await snapshot()}
        yield format_sse(bus.event_id(sent_seq), EVENT_HELLO, hello)
    else:
        sent_seq = int(last_event_id.partition(ID_SEPARATOR)[2])
        for event in replay:
            sent_seq = event.seq
            yield format_sse(bus.event_id(event.seq), event.type, event.data)
    while True:
        try:
            event = await asyncio.wait_for(subscriber.queue.get(), heartbeat_interval)
        except asyncio.TimeoutError:
            yield format_sse(bus.event_id(sent_seq), EVENT_HEARTBEAT, {})
            continue
        if event is None:
            return
        if event.seq > sent_seq:
            sent_seq = event.seq
            yield format_sse(bus.event_id(event.seq), event.type, event.data)


class EventStreamResponse(StreamingResponse):
    """Owns the subscriber of one stream and releases it when the response ends, however it ends, including before the first byte was sent, which an unstarted generator cannot do itself."""

    def __init__(self, bus: EventBus, subscriber: Subscriber, content: AsyncIterator[str]) -> None:
        super().__init__(content, media_type=SSE_MEDIA_TYPE, headers=SSE_HEADERS)
        self._bus = bus
        self._subscriber = subscriber

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._bus.unsubscribe(self._subscriber)


def open_event_stream(
    bus: EventBus,
    last_event_id: Optional[str],
    snapshot: Callable[[], Awaitable[dict]],
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
) -> EventStreamResponse:
    """Takes the subscriber and builds the response in one step, so the cap check and the subscribe cannot be split by another request. Raises [TooManySubscribers] at the cap."""
    subscriber = bus.subscribe()
    return EventStreamResponse(bus, subscriber, stream_events(bus, subscriber, last_event_id, snapshot, heartbeat_interval))


def close_on_exit_signal(bus: EventBus) -> Callable[[], None]:
    """On SIGINT or SIGTERM, schedules the bus to close on the running loop and calls the handler already installed. Returns a function that puts the handlers back; does nothing outside the main thread."""
    if threading.current_thread() is not threading.main_thread():
        return lambda: None
    loop = asyncio.get_running_loop()
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    wrapped = {sig: handler for sig, handler in previous.items() if callable(handler)}

    def close_then_forward(sig, frame):
        loop.call_soon_threadsafe(bus.close)
        wrapped[sig](sig, frame)

    for sig in wrapped:
        signal.signal(sig, close_then_forward)

    def restore() -> None:
        for sig, handler in wrapped.items():
            signal.signal(sig, handler)

    return restore
