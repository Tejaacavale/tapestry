import os
os.environ["GRPC_VERBOSITY"] = "NONE" 

import asyncio
import sys
import random
from concurrent import futures
import grpc.aio

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))
from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, tapestry_pb2_grpc, tapestry_pb2

INITIAL_NODES = int(os.environ.get("TAPESTRY_DYNAMIC_NODES", "50"))
JOINING_NODES = int(os.environ.get("TAPESTRY_DYNAMIC_JOINS", "50"))
START_PORT = int(os.environ.get("TAPESTRY_DYNAMIC_PORT", "56000"))
HOST = '127.0.0.1'
TOTAL_OPS = int(os.environ.get("TAPESTRY_DYNAMIC_OPS", "100"))
MIN_QUERY_SUCCESS_RATE = float(os.environ.get("TAPESTRY_DYNAMIC_MIN_RATE", "90.0"))

class TestEnv:
    # ... (__init__, start_node, bootstrap stay the same) ...
    def __init__(self):
        self.active_nodes = [] 
        self.objects = []

    async def start_node(self, port, id_val=None):
        node = TapestryNode(HOST, port, id_val)
        server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=5))
        tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(TapestryServicer(node), server)
        server.add_insecure_port(f'{HOST}:{port}')
        await server.start()
        return node, server

    async def bootstrap(self):
        print(f"\n[BOOT] Starting {INITIAL_NODES} initial nodes...")
        for i in range(INITIAL_NODES):
            n, s = await self.start_node(START_PORT + i)
            self.active_nodes.append((n, s))
        
        print("[BOOT] Linking core mesh...")
        nodes = [n for n, s in self.active_nodes]
        for node in nodes:
            for neighbor in nodes:
                if node.id != neighbor.id:
                    await node.add_neighbor_and_register(neighbor.get_address_pb())
        print(f"[BOOT] Core mesh operational with {len(self.active_nodes)} nodes.")

    async def run_simulation(self):
        print(f"\n[SIMULATION] Starting realistic workload simulation...")
        print(
            f"[CONFIG] initial={INITIAL_NODES} joins={JOINING_NODES} "
            f"ops={TOTAL_OPS} min_rate={MIN_QUERY_SUCCESS_RATE}%"
        )
        
        ops_performed = 0
        joined_count = 0
        successful_queries = 0
        total_queries = 0
        passed = False
        
        while ops_performed < TOTAL_OPS:
            op_type = random.random()
            
            try:  # [FIX] Wrap ALL operations in try/except to prevent crashing the test harness
                
                # --- JOIN ---
                if op_type < 0.15:
                    if joined_count < JOINING_NODES:
                        port = START_PORT + INITIAL_NODES + joined_count
                        new_node, server = await self.start_node(port)
                        gateway = random.choice(self.active_nodes)[0]
                        
                        success = await new_node.join_network(gateway.get_address_pb())
                        if success:
                            self.active_nodes.append((new_node, server))
                            joined_count += 1
                            print(f"  [OP: JOIN] Node {new_node.id[:6]} joined via {gateway.id[:6]}")
                        else:
                            await server.stop(0)
                
                # --- PUBLISH ---
                elif op_type < 0.40:
                    import hashlib
                    content = f"Data_{random.randint(1000,9999)}"
                    oid = hashlib.sha1(str(random.random()).encode()).hexdigest()
                    pub_node = self.active_nodes[random.randint(0, len(self.active_nodes)-1)][0]
                    
                    ptr = tapestry_pb2.ObjectPointer(object_id=oid, server_addr=pub_node.get_address_pb())
                    pub_node.store_object_pointer(ptr, 0, content)
                    
                    client = TapestryClient(pub_node.get_address_pb())
                    resp = await client.publish_object(ptr)
                    
                    if resp and resp.success:
                        self.objects.append({'id': oid, 'content': content, 'pub_id': pub_node.id})
                        print(f"  [OP: PUBLISH] {oid[:6]} stored at {pub_node.id[:6]}")
                    else:
                        print(f"  [OP: PUBLISH] Failed (RPC Error)")

                # --- FAIL ---
                elif op_type < 0.45:
                    if len(self.active_nodes) > INITIAL_NODES // 2:
                        idx = random.randint(0, len(self.active_nodes)-1)
                        node, server = self.active_nodes[idx]
                        print(f"  [OP: FAIL] Killing {node.id[:6]}")
                        dead_id = node.id
                        await node.graceful_exit()
                        await server.stop(0)
                        self.active_nodes.pop(idx)
                        # Drop objects hosted by the dead publisher so queries
                        # are not scored against unreachable replicas.
                        self.objects = [o for o in self.objects if o['pub_id'] != dead_id]

                # --- QUERY ---
                else:
                    if not self.objects: continue
                    target = random.choice(self.objects)
                    
                    # Ensure publisher is alive (simplification for test)
                    if not any(n[0].id == target['pub_id'] for n in self.active_nodes): continue
                    
                    client_node = self.active_nodes[random.randint(0, len(self.active_nodes)-1)][0]
                    client = TapestryClient(client_node.get_address_pb())
                    
                    total_queries += 1
                    # [FIX] This await caused the crash if it timed out. Now caught by except block.
                    resp = await client.route_to_object(client_node.get_address_pb(), target['id'])
                    
                    if resp and resp.found:
                        f_client = TapestryClient(resp.server_addr)
                        data = await f_client.fetch_object(target['id'])
                        if data and data.found and data.content == target['content']:
                            successful_queries += 1
                        else:
                            print(f"  [OP: QUERY] FAIL: Data Mismatch {target['id'][:6]}")
                    else:
                        print(f"  [OP: QUERY] FAIL: Lookup Failed {target['id'][:6]}")

            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None and getattr(task, "cancelling", lambda: 0)() > 0:
                    raise
                print("  [OP: ERROR] Operation cancelled by peer/network")
            except Exception as e:
                # Log the failure but KEEP GOING
                print(f"  [OP: ERROR] Operation failed: {e}")

            ops_performed += 1
            await asyncio.sleep(0.01)

        # --- SUMMARY ---
        print(f"\n[SIMULATION RESULTS]")
        print(f"  Total Operations: {ops_performed}")
        print(f"  Final Network Size: {len(self.active_nodes)}")
        if total_queries > 0:
            rate = (successful_queries / total_queries) * 100
            print(f"  Query Success Rate: {successful_queries}/{total_queries} ({rate:.1f}%)")
            if rate >= MIN_QUERY_SUCCESS_RATE:
                print("*** PASSED ***")
                passed = True
            else:
                print("*** FAILED (Rate too low) ***")
        else:
            print("[WARN] No queries performed.")
        return passed

    async def shutdown(self):
        print("\n[SHUTDOWN] Stopping all nodes...")
        await asyncio.gather(*[s.stop(0) for n, s in self.active_nodes])

async def main():
    env = TestEnv()
    passed = False
    try:
        await env.bootstrap()
        passed = await env.run_simulation()
    finally:
        await env.shutdown()
    return passed

if __name__ == '__main__':
    ok = asyncio.run(main())
    sys.exit(0 if ok else 1)