import os
os.environ["GRPC_VERBOSITY"] = "NONE" 

import asyncio
import sys
import random
import time
import hashlib
from concurrent import futures
import grpc.aio

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))
from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode, TapestryServicer, tapestry_pb2_grpc, tapestry_pb2

# --- Configuration ---
INITIAL_NODES = 40      
START_PORT = 59000
HOST = '127.0.0.1'
FILE_COUNT = 1000        
TEST_DURATION = 120      # Seconds per run
SEED = 42               # Fixed seed for reproducibility

class SimulationRun:
    def __init__(self, cache_enabled, run_id, start_port):
        self.cache_enabled = cache_enabled
        self.log_filename = f"latency_{'cache_enabled' if cache_enabled else 'cache_disabled'}.csv"
        self.start_port = start_port
        self.next_port = start_port
        
        self.active_nodes = [] 
        self.file_registry = [] 
        self.log_handle = None
        self.latencies = [] # Store latencies for average calculation

    def log_header(self):
        self.log_handle = open(self.log_filename, "w")
        self.log_handle.write("Time,NodeID,Type,LatencyMS\n")
        print(f"[{'CACHE ON' if self.cache_enabled else 'CACHE OFF'}] Logging to {self.log_filename}")

    def log_metric(self, node_id, op_type, latency):
        t = time.time()
        self.log_handle.write(f"{t:.2f},{node_id},{op_type},{latency:.4f}\n")
        self.log_handle.flush()
        self.latencies.append(latency)

    async def start_node(self):
        port = self.next_port
        self.next_port += 1
        
        # [CRITICAL] Pass the configuration flag to the node
        node = TapestryNode(HOST, port, cache_enabled=self.cache_enabled)
        
        # Just for this test, we can tweak internal params if needed
        if self.cache_enabled:
            # Tuned for test visibility: 5s L1 TTL to force L1 misses/refetches
            node.cache.l1_ttl = 5.0 
            node.cache.l1_capacity = 10

        server = grpc.aio.server(futures.ThreadPoolExecutor(max_workers=5))
        tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(TapestryServicer(node), server)
        server.add_insecure_port(f'{HOST}:{port}')
        await server.start()
        
        self.active_nodes.append((node, server))
        return node, server

    async def bootstrap(self):
        print(f"[{'CACHE ON' if self.cache_enabled else 'CACHE OFF'}] Bootstrapping {INITIAL_NODES} nodes...")
        for _ in range(INITIAL_NODES):
            await self.start_node()
        
        print("  Linking mesh...")
        nodes = [n for n, s in self.active_nodes]
        for node in nodes:
            for neighbor in nodes:
                if node.id != neighbor.id:
                    await node.add_neighbor_and_register(neighbor.get_address_pb())

        print(f"  Publishing {FILE_COUNT} files...")
        for i in range(FILE_COUNT):
            publisher = self.active_nodes[i % len(self.active_nodes)][0]
            content = f"Payload_{i}_{random.randint(1000,9999)}"
            oid = hashlib.sha1(content.encode()).hexdigest()
            
            ptr = tapestry_pb2.ObjectPointer(object_id=oid, server_addr=publisher.get_address_pb())
            publisher.store_object_pointer(ptr, 0, content)
            
            client = TapestryClient(publisher.get_address_pb())
            await client.publish_object(ptr)
            
            self.file_registry.append({
                'oid': oid,
                'content': content,
                'pub_id': publisher.id
            })
        
        print("  Network settled.")
        await asyncio.sleep(2) 

    async def run_load(self):
        print(f"  Starting load test ({TEST_DURATION}s)...")
        start_time = time.time()
        ops = 0
        
        while time.time() - start_time < TEST_DURATION:
            ops += 1
            elapsed = time.time() - start_time
            
            # Hot/Cold distribution: 20% of files get 80% of traffic
            if random.random() < 0.8:
                target_file = random.choice(self.file_registry[:int(FILE_COUNT*0.2)])
            else:
                target_file = random.choice(self.file_registry[int(FILE_COUNT*0.2):])
            
            candidates = [n for n, s in self.active_nodes if n.id != target_file['pub_id']]
            if not candidates: continue
            
            client = random.choice(candidates)
            
            t0 = time.perf_counter()
            try:
                data = await client.fetch_file(target_file['oid'])
                lat = (time.perf_counter() - t0) * 1000
                
                if data == target_file['content']:
                    self.log_metric(client.id[:6], "FETCH", lat)
                    if ops % 50 == 0: # Reduce console spam
                        print(f"    [{elapsed:5.1f}s] {client.id[:4]} -> {lat:6.2f}ms")
                else:
                    self.log_metric(client.id[:6], "FAIL_MISMATCH", lat)
            except Exception as e:
                pass

            # High throughput
            await asyncio.sleep(0.02)

    async def cleanup(self):
        print("  Cleaning up...")
        if self.log_handle: self.log_handle.close()
        await asyncio.gather(*[s.stop(0) for n, s in self.active_nodes])
        # Force garbage collection/socket release
        self.active_nodes = []

async def main():
    avg_on = 0.0
    avg_off = 0.0

    # --- RUN 1: CACHE ENABLED ---
    print("==========================================")
    print("RUN 1: CACHE ENABLED")
    print("==========================================")
    random.seed(SEED) # Reset seed for identical workload
    sim_on = SimulationRun(cache_enabled=True, run_id=1, start_port=START_PORT)
    sim_on.log_header()
    try:
        await sim_on.bootstrap()
        await sim_on.run_load()
        if sim_on.latencies:
            avg_on = sum(sim_on.latencies) / len(sim_on.latencies)
            print(f"  [RESULT] Average Latency (Cache ON): {avg_on:.4f} ms")
    finally:
        await sim_on.cleanup()
    
    # Wait for ports to clear
    await asyncio.sleep(5)

    # --- RUN 2: CACHE DISABLED ---
    print("\n==========================================")
    print("RUN 2: CACHE DISABLED")
    print("==========================================")
    random.seed(SEED) # Reset seed for identical workload
    # Shift ports to avoid TIME_WAIT collisions from previous run
    sim_off = SimulationRun(cache_enabled=False, run_id=2, start_port=START_PORT + 1000)
    sim_off.log_header()
    try:
        await sim_off.bootstrap()
        await sim_off.run_load()
        if sim_off.latencies:
            avg_off = sum(sim_off.latencies) / len(sim_off.latencies)
            print(f"  [RESULT] Average Latency (Cache OFF): {avg_off:.4f} ms")
    finally:
        await sim_off.cleanup()

    print("\n[DONE] Comparison complete.")
    print(f"Summary:")
    print(f"  Cache ON Average:  {avg_on:.4f} ms")
    print(f"  Cache OFF Average: {avg_off:.4f} ms")
    if avg_on > 0:
        print(f"  Speedup Factor:    {avg_off / avg_on:.2f}x")
    print(f"Data saved to:\n  - {sim_on.log_filename}\n  - {sim_off.log_filename}")

if __name__ == '__main__':
    asyncio.run(main())