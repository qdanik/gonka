"""Tests for how open event streams end when the server is told to stop."""

import asyncio
import signal
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from starlette.datastructures import State

import api.app as app_module
from api.events import EventBus, close_on_exit_signal

EXIT_SIGNALS = (signal.SIGINT, signal.SIGTERM)


@pytest.fixture
def server_handler():
    """Stands for the handler uvicorn installs before the lifespan startup; records the signals that reach it."""
    received = []

    def handler(sig, frame):
        received.append(sig)

    handler.received = received
    originals = {sig: signal.signal(sig, handler) for sig in EXIT_SIGNALS}
    yield handler
    for sig, original in originals.items():
        signal.signal(sig, original)


@pytest.fixture
def idle_app(monkeypatch):
    """The real app and lifespan, with managers, the vLLM proxy and the watchers stubbed."""
    for name in ("PowManager", "InferenceManager", "TrainManager", "ModelManager", "GPUManager"):
        manager = Mock()
        manager.return_value.is_running.return_value = False
        monkeypatch.setattr(app_module, name, manager)
    for name in ("start_vllm_proxy", "stop_vllm_proxy", "stop_backward_compatibility", "watch_state_changes", "watch_managers"):
        monkeypatch.setattr(app_module, name, AsyncMock())
    monkeypatch.setattr(app_module, "metrics_enabled", lambda: False)
    monkeypatch.setattr(app_module.app, "state", State())
    return app_module.app


# Test flow:
# 1. Start the real lifespan with a recording server handler installed, and subscribe to the event bus.
# 2. Raise SIGINT or SIGTERM.
# 3. Assert the server handler got the signal, the subscriber ends on the next loop step, and the original handlers are back after shutdown.
@pytest.mark.parametrize("sig", EXIT_SIGNALS)
@pytest.mark.asyncio
async def test_an_exit_signal_ends_open_streams_and_still_reaches_the_server_handler(idle_app, server_handler, sig):
    async with app_module.lifespan(idle_app):
        subscriber = idle_app.state.event_bus.subscribe()

        signal.raise_signal(sig)

        assert server_handler.received == [sig]
        assert subscriber.queue.empty(), "the bus must be closed on the event loop, not inside the signal handler"
        await asyncio.sleep(0)
        assert subscriber.queue.get_nowait() is None

    assert [signal.getsignal(s) for s in EXIT_SIGNALS] == [server_handler, server_handler]


# Test flow:
# 1. Start the app through TestClient, which runs the lifespan outside the main thread.
# 2. Read the installed signal handlers.
# 3. Assert the app started and the handlers did not change.
def test_a_lifespan_outside_the_main_thread_starts_and_leaves_the_handlers_alone(idle_app, server_handler):
    with TestClient(idle_app):
        assert [signal.getsignal(s) for s in EXIT_SIGNALS] == [server_handler, server_handler]


# Test flow:
# 1. Set SIGTERM to SIG_DFL or SIG_IGN.
# 2. Install the bus close on exit signals.
# 3. Assert SIGTERM keeps its disposition.
@pytest.mark.parametrize("disposition", [signal.SIG_DFL, signal.SIG_IGN])
@pytest.mark.asyncio
async def test_a_signal_nobody_handles_keeps_its_disposition(server_handler, disposition):
    signal.signal(signal.SIGTERM, disposition)

    restore = close_on_exit_signal(EventBus())

    assert signal.getsignal(signal.SIGTERM) == disposition
    restore()
