import asyncio
import sys
import os
import random
import time
from collections import namedtuple
import grpc.aio
import grpc
from concurrent import futures
import hashlib

# Add project root to path for imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, hex_to_int, GUID_LENGTH, BASE

# --- CONFIGURATION (env overrides for quicker smoke runs) ---
NUM_NODES = int(os.environ.get("TAPESTRY_LARGE_NODES", "100"))
START_PORT = int(os.environ.get("TAPESTRY_LARGE_PORT", "51000"))
NUM_OBJECTS = int(os.environ.get("TAPESTRY_LARGE_OBJECTS", "20"))
TEST_HOST = '127.0.0.1'

# Data structures to track our simulation
NodeInfo = namedtuple('NodeInfo', ['id', 'port', 'server', 'instance'])
ObjectInfo = namedtuple('ObjectInfo', ['id', 'content', 'publisher_idx'])

# --- HELPER: Global Knowledge Topology Builder ---
def get_best_candidate(target_prefix: str, all_nodes: list, self_index: int):
    """
    Scans ALL nodes to find a node that matches the 'target_prefix'.
    In a real network, this is done via Nearest Neighbor search.
    Here, we simulate perfect knowledge to build a valid table.
    """
    candidates = []
    for idx, node in enumerate(all_nodes):
        if idx == self_index:
            continue # Don't add self as neighbor
        
        # Check if node.id starts with target_prefix
        if node.id.startswith(target_prefix):
            candidates.append(node)
    
    # If we have matches, pick one. 
    # In a real system, we'd pick the one with lowest latency. 
    # Here, we pick random to distribute load, or the first one.
    if candidates:
        return random.choice(candidates)
    return None

async def configure_perfect_routing_tables(nodes_list):
    """
    Populates the routing table for every node according to the Tapestry spec:
    Level j, Digit i -> Node starting with Prefix(Self, j-1) + i
    """
    print(f"\n[TOPOLOGY] Building perfect routing tables for {len(nodes_list)} nodes...")
    count = 0
    
    for i, node_info in enumerate(nodes_list):
        my_node = node_info.instance
        my_id = my_node.id
        
        # Iterate Levels (0 to 40)
        for level in range(GUID_LENGTH):
            # Iterate Digits (0 to F)
            for digit in range(BASE):
                # Calculate the prefix required for this slot
                # Prefix = (My ID up to level) + (Digit in Hex)
                prefix_so_far = my_id[:level]
                target_digit_char = f"{digit:x}"
                target_prefix = prefix_so_far + target_digit_char
                
                # Optimization: If the target prefix is MY prefix, I don't need a neighbor 
                # (I am the match), unless I want to fill it for redundancy.
                # Tapestry usually leaves self-slots empty or null.
                if my_id.startswith(target_prefix):
                    continue

                # Find a node in the network that satisfies this prefix
                match = get_best_candidate(target_prefix, [n.instance for n in nodes_list], i)
                
                if match:
                    # Add it to the routing table
                    await my_node.add_neighbor_and_register(match.get_address_pb())
        
        count += 1
        if count % 10 == 0:
            print(f"  ...configured {count}/{len(nodes_list)} nodes.")

# --- SERVER MANAGEMENT ---
async def start_node(port):
    node = TapestryNode(TEST_HOST, port)
    # IDs are auto-generated (Random SHA-1)
    
    server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=1))
    from tapestry_node import tapestry_pb2_grpc
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(
        TapestryServicer(node), server
    )
    server.add_insecure_port(f'{TEST_HOST}:{port}')
    await server.start()
    return NodeInfo(node.id, port, server, node)

# --- TEST EXECUTION ---
async def run_large_scale_test():
    active_nodes = []
    passed = False
    
    print(f"--- TAPESTRY LARGE SCALE TEST ({NUM_NODES} Nodes) ---")
    
    try:
        # 1. Boot up 100 Nodes
        print(f"[BOOT] Starting {NUM_NODES} gRPC servers...")
        start_time = time.time()
        
        # Boot in batches to avoid overwhelming OS file descriptors
        tasks = []
        for i in range(NUM_NODES):
            port = START_PORT + i
            tasks.append(start_node(port))
            
        active_nodes = await asyncio.gather(*tasks)
        print(f"[BOOT] All nodes online in {time.time() - start_time:.2f}s.")

        # 2. Configure Network Topology
        await configure_perfect_routing_tables(active_nodes)
        
        # 3. Generate Random Objects
        print(f"\n[CONTENT] Generating {NUM_OBJECTS} random files...")
        objects = []
        for i in range(NUM_OBJECTS):
            # Random Content
            content = f"File_Content_{random.randint(1000,9999)}"
            # Hash content to get random Object ID (or just random SHA1)
            obj_id = hashlib.sha1(str(random.random()).encode()).hexdigest()
            
            # Pick a random publisher
            pub_idx = random.randint(0, NUM_NODES - 1)
            
            objects.append(ObjectInfo(obj_id, content, pub_idx))

        # 4. PUBLISH Phase
        print(f"\n[PHASE 1] Publishing {NUM_OBJECTS} Objects...")
        from tapestry_node import tapestry_pb2
        
        success_count = 0
        for obj in objects:
            publisher = active_nodes[obj.publisher_idx].instance
            
            # Setup local storage
            pointer = tapestry_pb2.ObjectPointer(
                object_id=obj.id,
                server_addr=publisher.get_address_pb()
            )
            publisher.local_objects[obj.id] = [{
                'pointer': pointer,
                'content': obj.content,
                'level': 0
            }]
            
            # Publish to network
            client = TapestryClient(publisher.get_address_pb())
            resp = await client.publish_object(pointer)
            
            if resp and resp.success:
                success_count += 1
            else:
                print(f"  FAILED to publish {obj.id[:6]}")
        
        print(f"[PHASE 1] Complete. {success_count}/{NUM_OBJECTS} published successfully.")
        
        # Wait for propagation (async tasks might be finishing up)
        await asyncio.sleep(2)

        # 5. QUERY Phase
        print(f"\n[PHASE 2] Querying Objects from Random Locations...")
        queries_passed = 0
        
        for obj in objects:
            # Pick a random client (ensure it's not the publisher for a real test)
            while True:
                client_idx = random.randint(0, NUM_NODES - 1)
                if client_idx != obj.publisher_idx:
                    break
            
            client_node = active_nodes[client_idx].instance
            client_grpc = TapestryClient(client_node.get_address_pb())
            
            # Route to Object
            lookup = await client_grpc.route_to_object(
                client_addr=client_node.get_address_pb(),
                object_id=obj.id
            )
            
            if lookup and lookup.found:
                # Fetch Content
                replica_client = TapestryClient(lookup.server_addr)
                fetch = await replica_client.fetch_object(obj.id)
                
                if fetch and fetch.found and fetch.content == obj.content:
                    queries_passed += 1
                else:
                    print(f"  [FAIL] Data Mismatch for {obj.id[:6]}")
            else:
                print(f"  [FAIL] Lookup failed for {obj.id[:6]} from Node {client_node.id[:6]}")

        print(f"\n[RESULTS] {queries_passed}/{NUM_OBJECTS} Queries Successful.")
        
        if queries_passed == NUM_OBJECTS and success_count == NUM_OBJECTS:
            print("\n*** LARGE SCALE TEST PASSED ***")
            passed = True
        else:
            print("\n*** LARGE SCALE TEST FAILED ***")

    except Exception as e:
        print(f"[CRITICAL ERROR] {e}")
        import traceback
        traceback.print_exc()
        
    finally:
        print(f"\n[CLEANUP] Stopping {len(active_nodes)} servers...")
        # Graceful shutdown
        await asyncio.gather(*[n.server.stop(0) for n in active_nodes], return_exceptions=True)
        print("Done.")

    return passed

if __name__ == '__main__':
    ok = asyncio.run(run_large_scale_test())
    sys.exit(0 if ok else 1)