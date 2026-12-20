"""Tests for GET /api/v1/events."""

import json
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient

import api.routes as api_routes
from api.app import app
from api.events import EVENT_BACKEND, EVENT_HELLO, MAX_SUBSCRIBERS, EventBus
from api.service_management import ServiceState


@pytest.fixture(autouse=True)
def idle_node():
    api_routes._vllm_versions_cache = None
    pow_manager, inference_manager, train_manager = Mock(), Mock(), Mock()
    for manager in (pow_manager, inference_manager, train_manager):
        manager.is_running.return_value = False
    inference_manager.vllm_runner = None
    inference_manager._async_stop = AsyncMock()
    app.state.pow_manager = pow_manager
    app.state.inference_manager = inference_manager
    app.state.train_manager = train_manager
    app.state.service_state = ServiceState.STOPPED
    yield
    api_routes._vllm_versions_cache = None


@pytest.fixture
def closed_bus():
    bus = EventBus()
    bus.close()
    app.state.event_bus = bus
    return bus


def frames(response) -> list:
    parsed = []
    for block in response.text.strip().split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.split("\n"))
        fields["data"] = json.loads(fields["data"])
        parsed.append(fields)
    return parsed


def test_events_are_served_as_an_event_stream_that_proxies_do_not_buffer(closed_bus):
    response = TestClient(app).get("/api/v1/events")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.headers["cache-control"] == "no-cache"
    assert response.headers["x-accel-buffering"] == "no"


def test_events_start_with_a_hello_carrying_the_boot_id_and_the_state(closed_bus):
    response = TestClient(app).get("/api/v1/events")

    hello = frames(response)[0]
    assert hello["event"] == EVENT_HELLO
    assert hello["data"]["boot_id"] == closed_bus.boot_id
    assert hello["data"]["state"]["state"] == "STOPPED"
    assert hello["data"]["state"]["event_stream"] == 1


def test_last_event_id_of_the_same_boot_replays_the_missed_events_without_a_hello(closed_bus):
    closed_bus.publish(EVENT_BACKEND, {"port": 8001, "healthy": True})
    closed_bus.publish(EVENT_BACKEND, {"port": 8001, "healthy": False})

    response = TestClient(app).get("/api/v1/events", headers={"Last-Event-ID": closed_bus.event_id(1)})

    replayed = frames(response)
    assert [(frame["id"], frame["data"]["healthy"]) for frame in replayed] == [(closed_bus.event_id(2), False)]


def test_last_event_id_of_another_boot_gets_a_hello(closed_bus):
    response = TestClient(app).get("/api/v1/events", headers={"Last-Event-ID": "another-boot:3"})

    assert [frame["event"] for frame in frames(response)] == [EVENT_HELLO]


def test_events_are_refused_when_the_stream_limit_is_reached():
    bus = EventBus()
    app.state.event_bus = bus
    bus._subscribers.update(object() for _ in range(MAX_SUBSCRIBERS))

    response = TestClient(app).get("/api/v1/events")

    assert response.status_code == 503
