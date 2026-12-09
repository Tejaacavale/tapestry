"""Unit tests for object pointer storage and transfer cleanup (Component B)."""

import pytest

from tapestry_node import tapestry_pb2
from tests.conftest import make_addr, make_node


def test_store_object_pointer_updates_existing_server():
    node = make_node("4200" + "0" * 36)
    ptr = tapestry_pb2.ObjectPointer(
        object_id="4200" + "1" * 36,
        server_addr=make_addr("1000" + "0" * 36, port=2),
    )
    node.store_object_pointer(ptr, level=2)
    node.store_object_pointer(ptr, level=3, content="payload")

    entries = node.local_objects[ptr.object_id]
    assert len(entries) == 1
    assert entries[0]["level"] == 3
    assert entries[0]["content"] == "payload"


@pytest.mark.asyncio
async def test_transfer_removes_pointer_after_success(monkeypatch):
    root = make_node("4200" + "0" * 36)
    better = make_addr("4210" + "0" * 36, port=2)
    root.insert_neighbor(better)

    oid = "4210" + "0" * 36
    ptr = tapestry_pb2.ObjectPointer(
        object_id=oid,
        server_addr=make_addr("1000" + "0" * 36, port=3),
    )
    root.store_object_pointer(ptr, level=2)
    assert oid in root.local_objects

    class FakeClient:
        def __init__(self, addr):
            self.addr = addr

        async def transfer_object(self, pointer):
            return tapestry_pb2.StatusResponse(success=True)

    monkeypatch.setattr(
        "tapestry_node.tapestry_node.TapestryClient",
        FakeClient,
    )

    await root.check_transfer_opportunity(better)
    assert oid not in root.local_objects


@pytest.mark.asyncio
async def test_transfer_keeps_pointer_when_rpc_fails(monkeypatch):
    root = make_node("4200" + "0" * 36)
    better = make_addr("4210" + "0" * 36, port=2)
    root.insert_neighbor(better)

    oid = "4210" + "0" * 36
    ptr = tapestry_pb2.ObjectPointer(
        object_id=oid,
        server_addr=make_addr("1000" + "0" * 36, port=3),
    )
    root.store_object_pointer(ptr, level=2)

    class FakeClient:
        def __init__(self, addr):
            pass

        async def transfer_object(self, pointer):
            return None

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    await root.check_transfer_opportunity(better)
    assert oid in root.local_objects


@pytest.mark.asyncio
async def test_transfer_keeps_locally_hosted_content(monkeypatch):
    """If this node is the content server, keep the local entry."""
    root = make_node("4210" + "0" * 36)
    better = make_addr("4211" + "0" * 36, port=2)
    root.insert_neighbor(better)

    oid = "4211" + "0" * 36
    ptr = tapestry_pb2.ObjectPointer(object_id=oid, server_addr=root.get_address_pb())
    root.store_object_pointer(ptr, level=3, content="mine")

    class FakeClient:
        def __init__(self, addr):
            self.called = False

        async def transfer_object(self, pointer):
            raise AssertionError("should not transfer self-hosted content pointer")

    monkeypatch.setattr("tapestry_node.tapestry_node.TapestryClient", FakeClient)
    await root.check_transfer_opportunity(better)
    assert oid in root.local_objects
    assert root.local_objects[oid][0]["content"] == "mine"
