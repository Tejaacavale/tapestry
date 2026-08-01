"""Unit tests for DualLayerCache TTL, eviction, and disable behavior."""

import time

from tapestry_node.lru_cache import DualLayerCache
from tapestry_node import tapestry_pb2


def test_l1_content_roundtrip():
    cache = DualLayerCache(enabled=True, l1_size=2, l1_ttl=60)
    cache.put_content("a", b"hello")
    assert cache.get_content("a") == b"hello"


def test_l1_ttl_expiry():
    cache = DualLayerCache(enabled=True, l1_size=2, l1_ttl=0.05)
    cache.put_content("a", b"stale-soon")
    time.sleep(0.07)
    assert cache.get_content("a") is None


def test_l1_lru_eviction():
    cache = DualLayerCache(enabled=True, l1_size=2, l1_ttl=60)
    cache.put_content("a", b"1")
    cache.put_content("b", b"2")
    cache.put_content("c", b"3")  # evicts a
    assert cache.get_content("a") is None
    assert cache.get_content("b") == b"2"
    assert cache.get_content("c") == b"3"


def test_l2_location_and_invalidate():
    cache = DualLayerCache(enabled=True, l2_size=2, l2_ttl=60)
    addr = tapestry_pb2.NodeAddress(id="abc", host="127.0.0.1", port=9)
    cache.put_location("obj", addr)
    assert cache.get_location("obj").port == 9
    cache.invalidate_location("obj")
    assert cache.get_location("obj") is None


def test_disabled_cache_is_noop():
    cache = DualLayerCache(enabled=False)
    cache.put_content("a", b"x")
    cache.put_location("a", tapestry_pb2.NodeAddress(id="1", host="h", port=1))
    assert cache.get_content("a") is None
    assert cache.get_location("a") is None
