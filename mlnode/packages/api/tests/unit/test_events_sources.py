"""Tests for what publishes to the event bus: the state watcher and the backend health loop."""

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest

import api.proxy as proxy_module
import api.watcher as watcher
from api.events import EVENT_BACKEND, EVENT_POW, EVENT_STATE, EventBus
from api.routes import StateResponse
from api.service_management import ServiceState

NO_WAIT = 0
FAILURE_BOUND = 5


def inference_state(poc_status: str, loaded_model: str = "model-a") -> StateResponse:
    return StateResponse(
        state=ServiceState.INFERENCE,
        poc_status=poc_status,
        inference_healthy=True,
        loaded_model=loaded_model,
    )


@pytest.mark.asyncio
async def test_state_watcher_publishes_only_changes_with_the_matching_event_type():
    bus = EventBus()
    snapshots = [
        inference_state("IDLE"),
        inference_state("IDLE"),
        inference_state("GENERATING"),
        inference_state("GENERATING", loaded_model="model-b"),
    ]
    exhausted = asyncio.Event()

    async def next_snapshot(app, current_state):
        if snapshots:
            return snapshots.pop(0)
        exhausted.set()
        await asyncio.Event().wait()

    app = Mock()
    with patch.object(watcher, "build_state", next_snapshot), patch.object(watcher, "current_service_state"):
        task = asyncio.create_task(watcher.watch_state_changes(app, bus, interval=NO_WAIT))
        await asyncio.wait_for(exhausted.wait(), FAILURE_BOUND)
        task.cancel()

    published = bus.replay_after(bus.event_id(0))
    assert [(event.type, event.data["poc_status"], event.data["loaded_model"]) for event in published] == [
        (EVENT_POW, "GENERATING", "model-a"),
        (EVENT_STATE, "GENERATING", "model-b"),
    ]


@pytest.mark.asyncio
async def test_backend_health_flip_calls_the_listener_once_per_change():
    bus = EventBus()
    flipped = asyncio.Event()
    response = Mock(status_code=200)
    response.json.return_value = {"status": "IDLE"}
    fake_client = Mock()
    fake_client.get = AsyncMock(return_value=response)

    def on_change(port: int, healthy: bool) -> None:
        bus.publish(EVENT_BACKEND, {"port": port, "healthy": healthy})
        flipped.set()

    saved = (proxy_module.vllm_backend_ports, proxy_module.vllm_client, proxy_module.on_backend_change)
    proxy_module.vllm_backend_ports = [8001]
    proxy_module.vllm_client = fake_client
    proxy_module.on_backend_change = on_change
    proxy_module.vllm_healthy.pop(8001, None)
    proxy_module.vllm_health_fail_streak.pop(8001, None)
    try:
        with patch.object(proxy_module, "start_backward_compatibility", AsyncMock()):
            task = asyncio.create_task(proxy_module._health_check_vllm(NO_WAIT))
            await asyncio.wait_for(flipped.wait(), FAILURE_BOUND)
            task.cancel()
    finally:
        proxy_module.vllm_backend_ports, proxy_module.vllm_client, proxy_module.on_backend_change = saved
        proxy_module.vllm_healthy.pop(8001, None)
        proxy_module.poc_status_by_port.pop(8001, None)

    published = bus.replay_after(bus.event_id(0))
    assert [(event.type, event.data) for event in published] == [(EVENT_BACKEND, {"port": 8001, "healthy": True})]
