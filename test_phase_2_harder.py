import asyncio
import sys
import os
from collections import namedtuple
import grpc.aio
import grpc
from concurrent import futures

# Add project root to path for imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, hex_to_int
from tapestry_node import tapestry_pb2
from tapestry_node import tapestry_pb2_grpc

# Configuration
TEST_HOST = '127.0.0.1'
START_PORT = 50020

# --- HARD TEST SCENARIO: Dense Table Mixed-Level Routing ---
# IDs (40 chars)
ID_1 = "1" * 40
ID_2 = "2" * 40
ID_3 = "55" + "a" * 38
ID_4 = "55" + "b" * 38
ID_5 = "55" + "c" + "0" * 37

# Object ID shares '55c' prefix with Node 5.
OBJECT_ID = "55" + "c" + "8" * 37
OBJECT_NAME = "hard_test_file.bin"
REPLICA_CONTENT = "Content stored on Node 1 (The Publisher/Replica)"

TestNodeConfig = namedtuple('TestNodeConfig', ['id', 'port'])
NODE_1 = TestNodeConfig(ID_1, START_PORT)
NODE_2 = TestNodeConfig(ID_2, START_PORT + 1)
NODE_3 = TestNodeConfig(ID_3, START_PORT + 2)
NODE_4 = TestNodeConfig(ID_4, START_PORT + 3)
NODE_5 = TestNodeConfig(ID_5, START_PORT + 4)

async def start_server_instance(node_config):
    node = TapestryNode(TEST_HOST, node_config.port)
    node.id = node_config.id
    
    if node_config.id == ID_1:
        replica_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=node.get_address_pb()
        )
        node.local_objects[OBJECT_ID] = [{
            'pointer': replica_pointer,
            'content': REPLICA_CONTENT,
            'level': 0 
        }]

    server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=1))
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(
        TapestryServicer(node), server
    )
    bind_address = f'{TEST_HOST}:{node_config.port}'
    server.add_insecure_port(bind_address)
    await server.start()
    return server, node

async def run_hard_test():
    servers = []
    try:
        # 1. Start Nodes
        s1, n1 = await start_server_instance(NODE_1)
        s2, n2 = await start_server_instance(NODE_2)
        s3, n3 = await start_server_instance(NODE_3)
        s4, n4 = await start_server_instance(NODE_4)
        s5, n5 = await start_server_instance(NODE_5)
        servers.extend([s1, s2, s3, s4, s5])
        await asyncio.sleep(1)

        print(f"\n[SETUP] Object ID: {OBJECT_ID[:6]}...")
        print(f"[SETUP] Path for Object: 1 -> 3 -> 5")
        print(f"[SETUP] Populating DENSE Routing Tables...")

        # 2. Configure Routing Table (DENSE)
        
        # --- NODE 1 SETUP ---
        # Level 0, Digit 5 -> Node 3 (Used for Object)
        await n1.add_neighbor_and_register(n3.get_address_pb())
        # Level 0, Digit 2 -> Node 2 (Extra Dense Link)
        await n1.add_neighbor_and_register(n2.get_address_pb())
        
        # --- NODE 2 SETUP ---
        # Just to be complete, Node 2 knows Node 3
        # Level 0, Digit 5 -> Node 3
        await n2.add_neighbor_and_register(n3.get_address_pb())
        
        # --- NODE 3 SETUP ---
        # Level 2, Digit 'c' -> Node 5 (Used for Object)
        await n3.add_neighbor_and_register(n5.get_address_pb())
        # Level 2, Digit 'b' -> Node 4 (Extra Dense Link)
        await n3.add_neighbor_and_register(n4.get_address_pb())
        
        # --- NODE 4 SETUP ---
        # Level 2, Digit 'c' -> Node 5
        await n4.add_neighbor_and_register(n5.get_address_pb())
        
        # ---------------------------------------------------------
        
        print("\n--- TEST: Multi-Level, Multi-Hop Publishing ---")
        
        client_to_n1 = TapestryClient(n1.get_address_pb())
        
        object_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=n1.get_address_pb()
        )
        
        # This call traverses 1 -> 3 -> 5
        # Even though Node 2 and 4 are in the tables, the routing logic
        # should correctly pick 3 and 5 because they match the Target digits.
        response = await client_to_n1.publish_object(object_pointer)
        
        if response.success:
            print("[SUCCESS] Publish call returned successfully.")
        else:
            print(f"[FAILURE] Publish call failed: {response.message}")

        await asyncio.sleep(1)
        
        # 3. Verification
        has_p1 = OBJECT_ID in n1.local_objects
        has_p3 = OBJECT_ID in n3.local_objects
        has_p5 = OBJECT_ID in n5.local_objects
        
        # Node 2 and 4 should NOT have the pointer because they are "sideways" neighbors
        # that were not chosen by the deterministic route for this specific Object ID.
        has_p2 = OBJECT_ID in n2.local_objects
        has_p4 = OBJECT_ID in n4.local_objects
        
        print(f"[CHECK] Node 1 (Source) has pointer? {has_p1}")
        print(f"[CHECK] Node 3 (Hop 1) has pointer?  {has_p3}")
        print(f"[CHECK] Node 5 (Root) has pointer?   {has_p5}")
        print(f"[CHECK] Node 2 (Unused Neighbor) has pointer? {has_p2} (Should be False)")
        print(f"[CHECK] Node 4 (Unused Neighbor) has pointer? {has_p4} (Should be False)")
        
        if has_p3 and has_p5 and not has_p2:
            print("\n[PASS] HARD TEST PASSED: Dense table correctly routed to best matches.")
        else:
            print("\n[FAIL] HARD TEST FAILED: Routing Error.")

    except Exception as e:
        print(f"[ERROR] Test crashed: {e}")
        import traceback
        traceback.print_exc()
    finally:
        print("\n--- Cleaning up ---")
        await asyncio.gather(*[s.stop(0) for s in servers])

if __name__ == '__main__':
    asyncio.run(run_hard_test())