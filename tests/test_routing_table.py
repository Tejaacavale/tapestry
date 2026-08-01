"""Unit tests for routing-table insertion, next-hop, and hole-filling helpers."""

from tests.conftest import make_addr, make_node


def test_insert_neighbor_fills_first_difference_slot():
    """With self-digit columns left empty, insert lands at the first differing digit."""
    node = make_node("abcd" + "0" * 36)
    peer = make_addr("abef" + "0" * 36, port=2)

    assert node.insert_neighbor(peer) is True

    # Levels 0-1 are shared prefix (self-digit columns) and stay empty.
    assert node.neighbor_map[0][0xA] is None
    assert node.neighbor_map[1][0xB] is None
    # First difference: level 2, digit 'e'
    assert node.neighbor_map[2][0xE].id == peer.id
    assert node.neighbor_map[3][0x0] is None


def test_insert_neighbor_skips_self_digit_column():
    """Self-digit columns stay empty so surrogate routing can advance levels."""
    node = make_node("1000" + "0" * 36)
    peer = make_addr("1100" + "0" * 36, port=2)

    node.insert_neighbor(peer)

    assert node.neighbor_map[0][1] is None
    assert node.neighbor_map[1][1].id == peer.id


def test_insert_neighbor_prefers_closer_guid():
    node = make_node("2000" + "0" * 36)
    far = make_addr("2fff" + "0" * 36, port=2)
    near = make_addr("2f00" + "0" * 36, port=3)

    node.insert_neighbor(far)
    node.insert_neighbor(near)

    # Both compete for level 1 / digit 'f'
    assert node.neighbor_map[1][0xF].id == near.id


def test_next_hop_follows_prefix_match():
    node = make_node("1000" + "0" * 36)
    hop = make_addr("4000" + "0" * 36, port=2)
    node.insert_neighbor(hop)

    dest = "4200" + "0" * 36
    nxt = node._next_hop(dest)
    assert nxt is not None
    assert nxt.id == hop.id


def test_next_hop_uses_surrogate_wraparound():
    """When exact digit is empty, wrap forward to next available digit."""
    node = make_node("1000" + "0" * 36)
    hop = make_addr("4000" + "0" * 36, port=2)
    node.insert_neighbor(hop)

    dest = "3000" + "0" * 36
    nxt = node._next_hop(dest)
    assert nxt is not None
    assert nxt.id == hop.id


def test_next_hop_excludes_dead_ids():
    node = make_node("1000" + "0" * 36)
    dead = make_addr("4000" + "0" * 36, port=2)
    alive = make_addr("5000" + "0" * 36, port=3)
    node.insert_neighbor(dead)
    node.insert_neighbor(alive)

    dest = "4000" + "0" * 36
    nxt = node._next_hop(dest, excluded_ids=[dead.id])
    assert nxt is not None
    assert nxt.id == alive.id


def test_required_prefix_and_find_neighbor_for_joiner_hole():
    """Hole filling must match the joining node's prefix, not the local cell."""
    existing = make_node("ffff" + "0" * 36)
    joiner = "0000" + "0" * 36
    # Peer that satisfies joiner hole (1,1) => prefix "01"
    needed = make_addr("0100" + "0" * 36, port=2)
    existing.insert_neighbor(needed)

    # Joiner hole (1, 1) needs prefix "01"
    required = existing._required_prefix(1, 1, joiner)
    assert required == "01"

    # Old bug: existing.neighbor_map[1][1] wants prefix "f1...", not "01".
    local_cell = existing.neighbor_map[1][1]
    assert local_cell is None or not local_cell.id.startswith("01")

    # Correct: scan for a neighbor matching the joiner's required prefix.
    found = existing.find_neighbor_for_prefix(required, excluded_ids={joiner})
    assert found is not None
    assert found.id == needed.id


def test_find_neighbor_can_suggest_self():
    existing = make_node("1234" + "0" * 36)
    joiner = "0000" + "0" * 36
    required = existing._required_prefix(0, 1, joiner)  # "1"
    found = existing.find_neighbor_for_prefix(required, excluded_ids={joiner})
    assert found is not None
    assert found.id == existing.id


def test_shared_prefix_len():
    node = make_node("abcd" + "0" * 36)
    assert node._get_shared_prefix_len("abcd" + "0" * 36, "abef" + "0" * 36) == 2
    assert node._get_shared_prefix_len("aaaa" + "0" * 36, "bbbb" + "0" * 36) == 0
