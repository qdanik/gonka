import importlib.util
from unittest.mock import AsyncMock, MagicMock

import pytest

import api.proxy as proxy_module

VARIABLE = "MLNODE_PROXY_READ_TIMEOUT_SEC"
PORT = 5001


def load_fresh_proxy():
    """Returns a second copy of the module, so the one other tests share keeps its state."""
    spec = importlib.util.spec_from_file_location("fresh_proxy", proxy_module.__file__)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Test flow:
#  1. Load the proxy without the variable, with an empty one and with 1920, and send a request through it to a fake backend.
#  2. Assert the backend may stay silent for 900 seconds by default and for 1920 when set, and no other limit appears.
@pytest.mark.asyncio
@pytest.mark.parametrize("value, seconds", [(None, 900), ("", 900), ("1920", 1920)])
async def test_the_read_limit_comes_from_the_environment(monkeypatch, value, seconds):
    if value is None:
        monkeypatch.delenv(VARIABLE, raising=False)
    else:
        monkeypatch.setenv(VARIABLE, value)
    proxy = load_fresh_proxy()
    proxy.setup_vllm_proxy([PORT])
    proxy.vllm_healthy[PORT] = True
    proxy.vllm_client = MagicMock()
    proxy.vllm_client.stream.return_value.__aenter__ = AsyncMock(return_value=MagicMock(status_code=200, headers={}))

    await proxy._proxy_request_to_backend(MagicMock(method="POST", headers={}, query_params={}), "/v1/videos/committed")

    timeout = proxy.vllm_client.stream.call_args.kwargs["timeout"]
    assert timeout.read == seconds
    assert timeout.connect is None and timeout.write is None and timeout.pool is None
