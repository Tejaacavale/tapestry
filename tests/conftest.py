import pytest

from tapestry_node import tapestry_pb2
from tapestry_node.tapestry_node import TapestryNode


def make_node(guid: str, port: int = 1) -> TapestryNode:
    return TapestryNode("127.0.0.1", port, id_val=guid)


def make_addr(guid: str, port: int = 1) -> tapestry_pb2.NodeAddress:
    return tapestry_pb2.NodeAddress(id=guid, host="127.0.0.1", port=port)


@pytest.fixture
def zero_guid():
    return "0" * 40
