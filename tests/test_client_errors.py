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
async def test_cancelled_error_is_reraised():
    client = TapestryClient(make_addr("a" * 40, port=1))

    class BoomStub:
        async def RouteToNode(self, request, timeout=None):
            raise asyncio.CancelledError()

    with patch("tapestry_node.tapestry_client.tapestry_pb2_grpc.TapestryNodeStub", return_value=BoomStub()):
        with patch.object(client, "_get_channel", return_value=MagicMock()):
            with pytest.raises(asyncio.CancelledError):
                await client.route_message(make_addr("b" * 40), "c" * 40, "payload")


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
