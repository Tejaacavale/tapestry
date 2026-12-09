"""
Self-contained RouteToNode test.

Previously this script required two manually started servers and hardcoded GUIDs,
and it updated a throwaway local node's routing table instead of the live server —
so it could never pass as written. This version boots both nodes in-process.
"""
import os
os.environ["GRPC_VERBOSITY"] = "NONE"

import asyncio
import sys
from concurrent import futures

import grpc.aio

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, tapestry_pb2_grpc
from tapestry_node import tapestry_pb2

HOST = '127.0.0.1'
NODE1_PORT = 50001
NODE2_PORT = 50002
# Deterministic IDs so routing is predictable: Node2 must hop to Node1 for dest=Node1.
NODE1_ID = "1000000000000000000000000000000000000000"
NODE2_ID = "2000000000000000000000000000000000000000"


async def start_node(node_id, port):
    node = TapestryNode(HOST, port, id_val=node_id)
    server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=2))
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(TapestryServicer(node), server)
    server.add_insecure_port(f'{HOST}:{port}')
    await server.start()
    return node, server


async def run_routing_test():
    servers = []
    passed = False
    try:
        print("--- Tapestry Routing Test (self-contained) ---")
        node1, s1 = await start_node(NODE1_ID, NODE1_PORT)
        node2, s2 = await start_node(NODE2_ID, NODE2_PORT)
        servers.extend([s1, s2])

        # Node2 learns about Node1 so it can forward RouteToNode.
        await node2.add_neighbor_and_register(node1.get_address_pb())
        await asyncio.sleep(0.2)

        client = TapestryClient(node2.get_address_pb())
        print(f"Routing from {NODE2_ID[:6]} -> {NODE1_ID[:6]} ...")
        response = await client.route_message(
            sender_addr=node2.get_address_pb(),
            destination_id=NODE1_ID,
            payload="Endaro Mahanubavulu Andiriki Vandanam",
        )

        if response is None:
            print("[FAIL] No response (RPC error).")
        elif response.success:
            print(f"[PASS] Route succeeded: {response.message}")
            passed = True
        else:
            print(f"[FAIL] Route failed: {response.message}")
    except Exception as e:
        print(f"[ERROR] {e}")
        import traceback
        traceback.print_exc()
    finally:
        await asyncio.gather(*[s.stop(0) for s in servers], return_exceptions=True)

    return passed


if __name__ == '__main__':
    ok = asyncio.run(run_routing_test())
    sys.exit(0 if ok else 1)
