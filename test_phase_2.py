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

# Configuration
TEST_HOST = '127.0.0.1'
PORT_A = 50020
PORT_B = 50021
PORT_C = 50022
PORT_D = 50023 

TestNodeConfig = namedtuple('TestNodeConfig', ['id', 'port'])

# --- STEP-LADDER TOPOLOGY SETUP ---
# We configure IDs to force a multi-hop path based on Prefix Matching levels.
# Target Prefix: "42..."

# Node A: Source. (Prefix "1...")
# Needs to find "4...". Will route to B.
NODE_A_ID = "1000000000000000000000000000000000000000" 

# Node B: Intermediate Hop. (Prefix "40...")
# Matches first digit "4". Needs to find "42...". Will route to C.
NODE_B_ID = "4000000000000000000000000000000000000000" 

# Node C: Root. (Prefix "42...")
# Matches "42...". Is the Root.
NODE_C_ID = "4200000000000000000000000000000000000000" 

# Node D: Another Client (Prefix "5...")
# Just to test lookup from a different angle.
NODE_D_ID = "5000000000000000000000000000000000000000"

# The Object lives at A, but its ID "belongs" to C.
OBJECT_ID = NODE_C_ID 
OBJECT_NAME = "step_ladder_data.bin"
REPLICA_CONTENT = "Valid Tapestry Topology Content"

from tapestry_node import tapestry_pb2
from tapestry_node import tapestry_pb2_grpc

NODE_A = TestNodeConfig(NODE_A_ID, PORT_A)
NODE_B = TestNodeConfig(NODE_B_ID, PORT_B)
NODE_C = TestNodeConfig(NODE_C_ID, PORT_C)
NODE_D = TestNodeConfig(NODE_D_ID, PORT_D)


async def start_server_instance(node_config):
    node = TapestryNode(TEST_HOST, node_config.port)
    node.id = node_config.id
    
    # Store the content on Node A (The Replica Server)
    if node_config.id == NODE_A_ID:
        replica_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=node.get_address_pb()
        )
        # Store locally so A knows it has the data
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

async def run_step_ladder_test():
    servers = []
    try:
        # 1. Start Nodes
        server_a, node_a = await start_server_instance(NODE_A)
        server_b, node_b = await start_server_instance(NODE_B)
        server_c, node_c = await start_server_instance(NODE_C)
        server_d, node_d = await start_server_instance(NODE_D)
        servers.extend([server_a, server_b, server_c, server_d])
        await asyncio.sleep(1) 

        print(f"\n[SETUP] Topology: A({NODE_A_ID[:4]}) -> B({NODE_B_ID[:4]}) -> C({NODE_C_ID[:4]})")

        # 2. Configure Routing Tables (The "Valid" Setup)
        # ---------------------------------------------------------
        
        # NODE A SETUP:
        # A matches nothing of "42...". It looks at Level 0, Digit 4.
        # We give it Node B ("40...") because B is a valid node starting with 4.
        await node_a.add_neighbor_and_register(node_b.get_address_pb())
        
        # NODE B SETUP:
        # B matches "4...". It looks at Level 1, Digit 2 (from "42...").
        # We give it Node C ("42...") because C is the valid node starting with 42.
        await node_b.add_neighbor_and_register(node_c.get_address_pb())
        
        # NODE D SETUP:
        # D ("5...") looks at Level 0, Digit 4 to find Object.
        # We give it Node B as well.
        await node_d.add_neighbor_and_register(node_b.get_address_pb())
        
        # ---------------------------------------------------------

        print("\n--- TEST 1: Publish Object (A -> B -> C) ---")
        print(f"[ACTION] Node A publishing Object {OBJECT_ID[:6]}...")
        
        object_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=node_a.get_address_pb()
        )

        client_to_a = TapestryClient(node_a.get_address_pb())
        await client_to_a.publish_object(object_pointer)
        
        await asyncio.sleep(0.5)

        # Verification Logic
        # 1. Node A (Source): Should have it (level 0).
        # 2. Node B (Hop): Should have it (level 1).
        # 3. Node C (Root): Should have it (level 2).
        
        has_b = OBJECT_ID in node_b.local_objects
        has_c = OBJECT_ID in node_c.local_objects
        
        print(f"[VERIFY] Intermediate Node B has pointer? {has_b}")
        print(f"[VERIFY] Root Node C has pointer?        {has_c}")
        
        if has_b and has_c:
            print("[RESULT] Test 1 PASSED: Multi-hop publication successful.")
        else:
            print("[RESULT] Test 1 FAILED: Path broken.")

        print("\n--- TEST 2: Route To Object (D -> B -> C -> A) ---")
        # D requests Object.
        # 1. D routes to "4..." -> B.
        # 2. B matches "4", routes to "42..." -> C.
        # 3. C is Root. C has pointer to A.
        # 4. C returns pointer to A.
        
        print(f"[ACTION] Node D requesting Object {OBJECT_ID[:6]}...")
        client_to_d = TapestryClient(node_d.get_address_pb())
        
        resp = await client_to_d.route_to_object(
            client_addr=node_d.get_address_pb(),
            object_id=OBJECT_ID
        )
        
        if resp.found:
            print(f"[LOOKUP] Success! Found pointer to server: {resp.server_addr.id[:6]}")
            if resp.server_addr.id == NODE_A_ID:
                print("[RESULT] Test 2 PASSED: Correctly resolved to Node A.")
            else:
                print(f"[RESULT] Test 2 FAILED: Resolved to wrong node {resp.server_addr.id[:6]}")
        else:
            print(f"[RESULT] Test 2 FAILED: Object not found. {resp.message}")

    except Exception as e:
        print(f"[ERROR] {e}")
        import traceback
        traceback.print_exc()
            
    finally:
        print("\n[CLEANUP] Stopping servers...")
        await asyncio.gather(*[server.stop(0) for server in servers])

if __name__ == '__main__':
    asyncio.run(run_step_ladder_test())