"""Join / leave semantic unit tests without full mesh bootstrap."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from tapestry_node import tapestry_pb2
from tapestry_node.tapestry_node import TapestryServicer
from tests.conftest import make_addr, make_node


@pytest.mark.asyncio
async def test_join_returns_false_when_multicast_fails(monkeypatch):
    node = make_node("1000" + "0" * 36)
    gateway = make_addr("2000" + "0" * 36, port=2)

    class FakeClient:
        def __init__(self, addr):
            self.addr = addr

        async def find_surrogate(self, target_id):
            return tapestry_pb2.FindSurrogateResponse(surrogate=gateway)

        async def initiate_multicast(self, new_node, holes):
            return tapestry_pb2.StatusResponse(success=False, message="boom")

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    ok = await node.join_network(gateway)
    assert ok is False


@pytest.mark.asyncio
async def test_join_returns_false_when_surrogate_missing(monkeypatch):
    node = make_node("1000" + "0" * 36)
    gateway = make_addr("2000" + "0" * 36, port=2)

    class FakeClient:
        def __init__(self, addr):
            pass

        async def find_surrogate(self, target_id):
            return None

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    ok = await node.join_network(gateway)
    assert ok is False


@pytest.mark.asyncio
async def test_multicast_hole_fill_uses_joiner_prefix(monkeypatch):
    """Existing node ffff... should suggest an '01...' peer for joiner hole (1,1)."""
    existing = make_node("ffff" + "0" * 36)
    needed = make_addr("0100" + "0" * 36, port=2)
    existing.insert_neighbor(needed)

    joiner = make_addr("0000" + "0" * 36, port=3)
    hole = 1 * 16 + 1  # level 1, digit 1 => joiner needs prefix "01"
    servicer = TapestryServicer(existing)

    suggested = []

    class FakeClient:
        def __init__(self, addr):
            self.addr = addr

        async def suggest_neighbor(self, neighbor, level, digit):
            suggested.append((neighbor.id, level, digit))
            return tapestry_pb2.StatusResponse(success=True)

        async def send_multicast(self, *args, **kwargs):
            return tapestry_pb2.StatusResponse(success=True)

        async def add_backpointer(self, sender):
            return tapestry_pb2.StatusResponse(success=True)

        async def transfer_object(self, pointer):
            return tapestry_pb2.StatusResponse(success=True)

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)

    await servicer._handle_multicast_logic(joiner, prefix_len=0, holes=[hole])
    # Allow create_task suggestions to run
    await asyncio_sleep_flush()

    assert any(n_id == needed.id and lvl == 1 and dig == 1 for n_id, lvl, dig in suggested)


async def asyncio_sleep_flush():
    import asyncio
    await asyncio.sleep(0)
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_graceful_exit_clears_local_state(monkeypatch):
    node = make_node("4200" + "0" * 36)
    ptr = tapestry_pb2.ObjectPointer(
        object_id="4200" + "1" * 36,
        server_addr=make_addr("1000" + "0" * 36, port=2),
    )
    node.store_object_pointer(ptr, level=2)
    node.backpointers["abcd"] = make_addr("abcd" + "0" * 36, port=3)

    class FakeClient:
        def __init__(self, addr):
            pass

        async def notify_leave(self, *args, **kwargs):
            return tapestry_pb2.StatusResponse(success=True)

        async def publish_object(self, pointer):
            return tapestry_pb2.StatusResponse(success=True)

        async def unpublish_object(self, pointer):
            return tapestry_pb2.StatusResponse(success=True)

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    # Speed up settle sleep
    monkeypatch.setattr("tapestry_node.tapestry_node.asyncio.sleep", AsyncMock())

    await node.graceful_exit()
    assert node.local_objects == {}
    assert node.backpointers == {}
