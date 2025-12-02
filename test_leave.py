import asyncio
import sys
import os
from collections import namedtuple
import grpc.aio
from concurrent import futures

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer
from tapestry_node import tapestry_pb2

# Config
TEST_HOST = '127.0.0.1'
PORT_START = 54000

# IDs for Topology A -> B -> C
# A matches 0 digits of C. B matches 1 digit of C. C matches 2 digits.
ID_A = "1000000000000000000000000000000000000000"
ID_B = "4000000000000000000000000000000000000000"
ID_C = "4200000000000000000000000000000000000000"

# Object 1 (For Withdrawal Test): Rooted at C
OBJ_1 = "4200000000000000000000000000000000000001" 

# Object 2 (For Transfer Test): Rooted at C
OBJ_2 = "4200000000000000000000000000000000000002"

async def start_node(id_val, port):
    node = TapestryNode(TEST_HOST, port)
    node.id = id_val
    server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=1))
    from tapestry_node import tapestry_pb2_grpc
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(
        TapestryServicer(node), server
    )
    server.add_insecure_port(f'{TEST_HOST}:{port}')
    await server.start()
    return node, server

async def run_full_exit_test():
    servers = []
    try:
        print("--- SETUP: Booting Nodes A, B, C ---")
        node_a, s_a = await start_node(ID_A, PORT_START)
        node_b, s_b = await start_node(ID_B, PORT_START+1)
        node_c, s_c = await start_node(ID_C, PORT_START+2)
        servers.extend([s_a, s_b, s_c])
        await asyncio.sleep(1)

        # Build Topology (A -> B -> C)
        # Note: We use add_neighbor_and_register to ensure backpointers exist!
        print("[SETUP] Linking A -> B -> C...")
        await node_a.add_neighbor_and_register(node_b.get_address_pb())
        await node_b.add_neighbor_and_register(node_c.get_address_pb())
        
        # C needs to know B so it can fallback to B when it leaves
        await node_c.add_neighbor_and_register(node_b.get_address_pb())

        # ==========================================
        # TEST CASE 1: WITHDRAWAL (Server Leaves)
        # ==========================================
        print("\n=== TEST 1: SERVER WITHDRAWAL ===")
        print(f"[ACTION] Node A publishing Object 1 ({OBJ_1[:6]})...")
        
        ptr1 = tapestry_pb2.ObjectPointer(object_id=OBJ_1, server_addr=node_a.get_address_pb())
        
        # A publishes. Path: A -> B -> C.
        client_a = TapestryClient(node_a.get_address_pb())
        await client_a.publish_object(ptr1)
        await asyncio.sleep(0.5)
        
        if OBJ_1 in node_c.local_objects:
            print("[VERIFY] Object 1 rooted at C. Good.")
        else:
            print("[FAIL] Setup failed. Object 1 not at C.")
            return

        print(f"[ACTION] Node A (Server) performing Graceful Exit...")
        # A should detect it owns OBJ_1. It should route Unpublish to C.
        await node_a.graceful_exit()
        await asyncio.sleep(0.5)
        
        print("[VERIFY] Checking Root (Node C)...")
        if OBJ_1 not in node_c.local_objects:
            print("[PASS] SUCCESS: Pointer for Object 1 removed from Root.")
        else:
            print("[FAIL] Pointer still exists at Root.")
            
        # Restart A for the next test (or pretend it comes back)
        # Actually, simpler to just use B as the server for the next test.

        # ==========================================
        # TEST CASE 2: TRANSFER (Root Leaves)
        # ==========================================
        print("\n=== TEST 2: ROOT TRANSFER ===")
        print(f"[ACTION] Node B publishing Object 2 ({OBJ_2[:6]})...")
        
        # B publishes. Path: B -> C. (C is Root)
        ptr2 = tapestry_pb2.ObjectPointer(object_id=OBJ_2, server_addr=node_b.get_address_pb())
        
        client_b = TapestryClient(node_b.get_address_pb())
        await client_b.publish_object(ptr2)
        await asyncio.sleep(0.5)
        
        if OBJ_2 in node_c.local_objects:
            print("[VERIFY] Object 2 rooted at C. Good.")
        else:
            print("[FAIL] Setup failed. Object 2 not at C.")
            return

        print(f"[ACTION] Node C (Root) performing Graceful Exit...")
        # C should detect it holds a pointer for OBJ_2 (but is not server).
        # C calculates new root. Excludes self. Finds B (or whoever is best).
        # Since C knows B, and B matches prefix "4...", B becomes the surrogate root for "42...".
        
        await node_c.graceful_exit()
        await asyncio.sleep(1.0) # Give time for RPCs
        
        print("[VERIFY] Checking New Root (Node B)...")
        if OBJ_2 in node_b.local_objects:
            print("[PASS] SUCCESS: Pointer for Object 2 transferred to Node B.")
        else:
            print("[FAIL] Transfer failed. Node B has no pointer.")
            print(f"Node B Objects: {node_b.local_objects.keys()}")

    except Exception as e:
        print(f"[ERROR] {e}")
        import traceback
        traceback.print_exc()
    finally:
        print("\n[CLEANUP] Stopping servers...")
        await asyncio.gather(*[s.stop(0) for s in servers])

if __name__ == '__main__':
    asyncio.run(run_full_exit_test())