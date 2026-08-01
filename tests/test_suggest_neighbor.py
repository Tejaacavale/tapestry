"""Tests for SuggestNeighbor hole-filling semantics."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from tapestry_node import tapestry_pb2
from tapestry_node.tapestry_node import TapestryServicer
from tests.conftest import make_addr, make_node


@pytest.mark.asyncio
async def test_suggest_neighbor_fills_exact_slot():
    node = make_node("0000" + "0" * 36)
    servicer = TapestryServicer(node)
    neighbor = make_addr("1000" + "0" * 36, port=2)

    request = tapestry_pb2.SuggestNeighborRequest(
        neighbor=neighbor, level=0, digit=1
    )
    resp = await servicer.SuggestNeighbor(request, context=MagicMock())

    assert resp.success is True
    assert node.neighbor_map[0][1].id == neighbor.id


@pytest.mark.asyncio
async def test_suggest_neighbor_rejects_mismatched_prefix():
    node = make_node("0000" + "0" * 36)
    servicer = TapestryServicer(node)
    # Hole (0,1) requires prefix "1", but neighbor starts with "2"
    neighbor = make_addr("2000" + "0" * 36, port=2)

    request = tapestry_pb2.SuggestNeighborRequest(
        neighbor=neighbor, level=0, digit=1
    )
    resp = await servicer.SuggestNeighbor(request, context=MagicMock())

    assert resp.success is False
    assert node.neighbor_map[0][1] is None


@pytest.mark.asyncio
async def test_suggest_neighbor_does_not_use_shared_prefix_only():
    """Regression: old code called add_neighbor_and_register and ignored (level,digit)."""
    # Node shares long prefix with suggested neighbor, but hole is at level 0 digit 5
    node = make_node("abcd" + "0" * 36)
    servicer = TapestryServicer(node)
    neighbor = make_addr("5000" + "0" * 36, port=2)

    request = tapestry_pb2.SuggestNeighborRequest(
        neighbor=neighbor, level=0, digit=5
    )
    resp = await servicer.SuggestNeighbor(request, context=MagicMock())
    assert resp.success is True
    assert node.neighbor_map[0][5].id == neighbor.id
