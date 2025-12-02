import asyncio
import sys
import os
from collections import namedtuple
import grpc.aio
import grpc
import random
from concurrent import futures
import hashlib

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, hex_to_int, GUID_LENGTH, GUID_BITS
from tapestry_node import tapestry_pb2
from tapestry_node import tapestry_pb2_grpc

# Configuration
TEST_HOST = '127.0.0.1'
PORT_A = 50010
PORT_B = 50011
PORT_C = 50012
PORT_D = 50013 

OBJECT_NAME = "my_critical_data_backup_q3.zip"
REPLICA_CONTENT = "This is the actual file content stored on Node A."

TestNodeConfig = namedtuple('TestNodeConfig', ['id', 'port'])

NODE_A_ID = "1111111111111111111111111111111111111111" 
NODE_B_ID = "2222222222222222222222222222222222222222" 
NODE_C_ID = "3333333333333333333333333333333333333333" 
NODE_D_ID = "4444444444444444444444444444444444444444" 

OBJECT_ID = "3333333333333333333333333333333333333333"

NODE_A = TestNodeConfig(NODE_A_ID, PORT_A)
NODE_B = TestNodeConfig(NODE_B_ID, PORT_B)
NODE_C = TestNodeConfig(NODE_C_ID, PORT_C)
NODE_D = TestNodeConfig(NODE_D_ID, PORT_D)

async def start_server_instance(node_config):
    node = TapestryNode(TEST_HOST, node_config.port)
    node.id = node_config.id
    
    # Store the REAL content on the Replica Server (Node A)
    if node_config.id == NODE_A_ID:
        replica_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=node.get_address_pb()
        )
        # Store BOTH the pointer (for logic consistency) AND the content key (for FetchObject)
        node.local_objects[OBJECT_ID] = [{
            'pointer': replica_pointer,
            'content': REPLICA_CONTENT, # <--- This is what FetchObject looks for
            'level': 0 
        }]
        
    server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=1))
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(
        TapestryServicer(node), server
    )
    bind_address = f'{TEST_HOST}:{node_config.port}'
    server.add_insecure_port(bind_address)
    await server.start()
    print(f"[BOOT] Started Node {node_config.id[:6]} on {node_config.port}")
    return server, node 

# --- REAL Content Fetch Simulation ---
async def perform_content_fetch(replica_addr: tapestry_pb2.NodeAddress, object_id: str):
    """
    Connects to the replica node and performs the FetchObject RPC to get actual data.
    """
    print(f"  [FETCH] Connecting to replica at {replica_addr.host}:{replica_addr.port}...")
    replica_client = TapestryClient(replica_addr)
    
    # Call the new RPC
    response = await replica_client.fetch_object(object_id)
    
    if response.found:
        print(f"  [FETCH SUCCESS] Content received! Size: {len(response.content)} bytes")
        print(f"  [CONTENT VERIFICATION] Received: '{response.content}'")
        if response.content == REPLICA_CONTENT:
            print("  [INTEGRITY CHECK] PASSED: Content matches exactly.")
        else:
            print("  [INTEGRITY CHECK] FAILED: Content mismatch.")
    else:
        print(f"  [FETCH FAILURE] Replica responded but did not return content: {response.message}")

async def run_complex_tests():
    servers = []
    try:
        server_a, node_a_instance = await start_server_instance(NODE_A)
        server_b, node_b_instance = await start_server_instance(NODE_B)
        server_c, node_c_instance = await start_server_instance(NODE_C)
        server_d, node_d_instance = await start_server_instance(NODE_D)
        servers.extend([server_a, server_b, server_c, server_d])
        await asyncio.sleep(1) 

        print("\n[SETUP] Configuring Valid Multi-Hop Topology (A -> D -> C)...")
        # Previous A->B->C failed because A('1') hits self before B('2') when looking for '3'.
        # New Path: A('1') -> D('4') -> C('3').
        
        # Node A ('1...') targeting '3...'. 
        # Scan '3', '4'. Finds D at '4'. (4 is hit before 1 in wrap-around). Valid surrogate.
        await node_a_instance.add_neighbor_and_register(node_d_instance.get_address_pb())
        
        # Node D ('4...') targeting '3...'.
        # Needs neighbor at '3'. Finds C. Valid direct match.
        await node_d_instance.add_neighbor_and_register(node_c_instance.get_address_pb())
        
        # Node B ('2...') targeting '3...'.
        # Needs neighbor at '3'. Finds C. Valid direct match.
        await node_b_instance.add_neighbor_and_register(node_c_instance.get_address_pb())

        # Note: Node C is the Root for '3...', so it stops there.

        print("\n--- TEST 1: Publish Object ---")
        object_pointer = tapestry_pb2.ObjectPointer(
            object_id=OBJECT_ID,
            server_addr=node_a_instance.get_address_pb()
        )
        client_to_node_a = TapestryClient(node_a_instance.get_address_pb())
        response = await client_to_node_a.publish_object(object_pointer)
        
        if response.success:
            print(f"[RESULT 1: SUCCESS] Object {OBJECT_ID[:6]} published successfully.")
        else:
            print(f"[RESULT 1: FAILURE] Object publication failed.")

        await asyncio.sleep(0.5)

        print("\n--- TEST 2: Route To Object & Real Data Transfer ---")
        print(f"[SETUP] Node D ('4...') looking up Object ('3...')")
        
        client_to_node_d = TapestryClient(node_d_instance.get_address_pb())
        
        # 1. Lookup the object location
        # D knows C directly. C is root. C has pointer to A.
        lookup_response = await client_to_node_d.route_to_object(
            client_addr=node_d_instance.get_address_pb(),
            object_id=OBJECT_ID
        )
        
        if lookup_response.found and lookup_response.server_addr.id == NODE_A_ID:
            print("[LOOKUP SUCCESS] Replica address located via Tapestry Ring.")
            
            # 2. Perform the REAL data fetch
            await perform_content_fetch(lookup_response.server_addr, OBJECT_ID)
        else:
            print(f"[LOOKUP FAILURE] Object lookup failed: {lookup_response.message}")
            
    except Exception as e:
        print(f"\n[FATAL ERROR] Test failed during execution: {e}")
        import traceback
        traceback.print_exc()
        
    finally:
        print("\n--- Shutting Down Servers ---")
        await asyncio.gather(*[server.stop(0) for server in servers])
        print("All servers shut down.")

if __name__ == '__main__':
    try:
        asyncio.run(run_complex_tests())
    except KeyboardInterrupt:
        print("Test stopped by user.")