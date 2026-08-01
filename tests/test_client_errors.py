"""Client error-handling tests."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tapestry_node import tapestry_pb2
from tapestry_node.tapestry_client import TapestryClient, _CHANNEL_CACHE
from tapestry_node.tapestry_node import TapestryNode
from tests.conftest import make_addr, make_node


@pytest.fixture(autouse=True)
def clear_channel_cache():
    _CHANNEL_CACHE.clear()
    yield
    _CHANNEL_CACHE.clear()


@pytest.mark.asyncio
async def test_cancelled_error_is_reraised_when_task_cancelling():
    client = TapestryClient(make_addr("a" * 40, port=1))
    started = asyncio.Event()

    class HangStub:
        async def RouteToNode(self, request, timeout=None):
            started.set()
            await asyncio.Event().wait()  # block until task is cancelled

    async def runner():
        with patch(
            "tapestry_node.tapestry_client.tapestry_pb2_grpc.TapestryNodeStub",
            return_value=HangStub(),
        ):
            with patch.object(client, "_get_channel", return_value=MagicMock()):
                return await client.route_message(
                    make_addr("b" * 40), "c" * 40, "payload"
                )

    task = asyncio.create_task(runner())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_peer_cancel_returns_none():
    """grpc.aio often raises CancelledError on dead peers; treat as RPC miss."""
    client = TapestryClient(make_addr("a" * 40, port=1))

    class BoomStub:
        async def RouteToNode(self, request, timeout=None):
            raise asyncio.CancelledError()

    with patch("tapestry_node.tapestry_client.tapestry_pb2_grpc.TapestryNodeStub", return_value=BoomStub()):
        with patch.object(client, "_get_channel", return_value=MagicMock()):
            result = await client.route_message(make_addr("b" * 40), "c" * 40, "payload")
            assert result is None


@pytest.mark.asyncio
async def test_fetch_file_handles_none_fetch_response(monkeypatch):
    node = make_node("1000" + "0" * 36)
    oid = "4200" + "0" * 36

    class FakeClient:
        def __init__(self, addr):
            self.addr = addr

        async def route_to_object(self, client_addr, object_id):
            return tapestry_pb2.ObjectResponse(
                found=True, server_addr=make_addr("4200" + "0" * 36, port=9)
            )

        async def fetch_object(self, object_id):
            return None

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    result = await node.fetch_file(oid)
    assert result is None
