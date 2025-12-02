import grpc.aio
import hashlib
import random
import asyncio
import sys
import argparse

# Import the generated gRPC files
from . import tapestry_pb2
from . import tapestry_pb2_grpc
from .tapestry_client import TapestryClient
from .lru_cache import DualLayerCache

# --- Tapestry Constants ---
BASE = 16
GUID_BITS = 160 
GUID_LENGTH = GUID_BITS // 4 
LEVELS = GUID_LENGTH 

def hex_to_int(digit):
    return int(digit, 16)

class TapestryNode:
    """
    Represents a single node in the Tapestry overlay network with full dynamic capabilities.
    """
    def __init__(self, host, port, id_val=None, cache_enabled= True):
        self.host = host
        self.port = port
        self.id = id_val if id_val else self._generate_guid()

        # 1. Routing Table: [Level][Digit] -> NodeAddress
        self.neighbor_map = [[None for _ in range(BASE)] for _ in range(LEVELS)]
        
        # 2. Local Object Pointer Database
        self.local_objects = {} 

        # 3. Backpointers
        self.backpointers = {}

        # 4. Cache
        self.cache = DualLayerCache(
            enabled=cache_enabled, 
            l1_ttl=30,   # Fast expiry for content
            l2_ttl=600   # Slow expiry for locations
        )

    def _generate_guid(self):
        data = f"{self.host}:{self.port}:{random.random()}"
        return hashlib.sha1(data.encode()).hexdigest()

    def get_address_pb(self):
        return tapestry_pb2.NodeAddress(id=self.id, host=self.host, port=self.port)
    
    def _get_shared_prefix_len(self, id1, id2):
        limit = min(len(id1), len(id2))
        p = 0
        for i in range(limit):
            if id1[i] == id2[i]: p += 1
            else: break
        return p

    def store_object_pointer(self, pointer, level, content=None):
        oid = pointer.object_id
        if oid not in self.local_objects:
            self.local_objects[oid] = []
        
        for entry in self.local_objects[oid]:
            if entry['pointer'].server_addr.id == pointer.server_addr.id:
                entry['level'] = level
                if content: entry['content'] = content
                return

        entry = {'pointer': pointer, 'level': level}
        if content: entry['content'] = content
        self.local_objects[oid].append(entry)

    def _next_hop(self, destination_id: str, excluded_ids=None):
        if excluded_ids is None: excluded_ids = []
        current_id = self.id
        
        if self.id in excluded_ids:
            current_level = 0
        else:
            current_level = self._get_shared_prefix_len(current_id, destination_id)

        while current_level < GUID_LENGTH:
            target_digit = hex_to_int(destination_id[current_level])
            my_digit_at_level = hex_to_int(current_id[current_level])
            
            matched_self = False

            # Surrogate Search Loop
            for i in range(BASE):
                d = (target_digit + i) % BASE
                neighbor = self.neighbor_map[current_level][d]

                if neighbor is not None:
                    if neighbor.id in excluded_ids: continue
                    if neighbor.id == self.id: continue
                    return neighbor

                if d == my_digit_at_level:
                    if self.id in excluded_ids: continue
                    matched_self = True
                    break 
            
            if matched_self:
                current_level += 1
            else:
                return None
        return None

    async def add_neighbor_and_register(self, node_address: tapestry_pb2.NodeAddress):
        if node_address.id == self.id:
            return

        level = self._get_shared_prefix_len(self.id, node_address.id)
        
        if level < GUID_LENGTH:
            digit = hex_to_int(node_address.id[level])
            self.neighbor_map[level][digit] = node_address

            # Check for object transfers and register backpointer
            asyncio.create_task(self.check_transfer_opportunity(node_address))
            asyncio.create_task(self._safe_register(node_address))

    async def _safe_register(self, node_address):
        try:
            client = TapestryClient(node_address)
            await client.add_backpointer(self.get_address_pb())
        except: pass

    async def check_transfer_opportunity(self, new_node_addr):
        """
        Checks if the new neighbor is a better root for any locally held pointers.
        If so, transfers them. (Component B of Join)
        """
        keys_copy = list(self.local_objects.keys())
        for oid in keys_copy:
            next_hop = self._next_hop(oid)
            
            if next_hop and next_hop.id == new_node_addr.id:
                for entry in self.local_objects[oid]:
                    ptr = entry['pointer']
                    if ptr.server_addr.id != self.id:
                        try:
                            client = TapestryClient(new_node_addr)
                            await client.transfer_object(ptr)
                        except: pass

    def _find_replacement_at_level(self, level, excluded_id=None):
        if level >= LEVELS: return None
        for l in range(level, LEVELS):
            for neighbor in self.neighbor_map[l]:
                if neighbor and neighbor.id != self.id:
                    if excluded_id and neighbor.id == excluded_id: continue
                    return neighbor
        return None

    # --- [FIX] Updated Join Logic per Paper (Components A & B) ---
    async def join_network(self, gateway_addr: tapestry_pb2.NodeAddress):
        print(f"[{self.id[:6]}] Joining network via gateway {gateway_addr.id[:6]}...")
        
        # 1. Find Surrogate
        client = TapestryClient(gateway_addr)
        resp = await client.find_surrogate(self.id)
        if not resp or not resp.surrogate:
            print(f"[{self.id[:6]}] Join failed: Could not find surrogate.")
            return False
            
        surrogate = resp.surrogate

        # [FIX] Identify Holes: Calculate empty slots to ask network to fill
        # Encoded as: level * BASE + digit
        holes_list = []
        for l in range(LEVELS):
            for d in range(BASE):
                if self.neighbor_map[l][d] is None:
                    holes_list.append(l * BASE + d)

        # [FIX] "Acknowledged" Multicast
        # We WAIT for this to finish. During this wait:
        # 1. Existing nodes update their tables.
        # 2. Existing nodes transfer objects to us (Component B).
        # 3. Existing nodes send SuggestNeighbor RPCs to fill our holes (Component A).
        s_client = TapestryClient(surrogate)
        try:
            await s_client.initiate_multicast(self.get_address_pb(), holes=holes_list)
        except Exception as e:
            print(f"Multicast failed: {e}")
        
        # Add the surrogate itself as a fallback
        await self.add_neighbor_and_register(surrogate)
        
        await asyncio.sleep(1)
        print(f"[{self.id[:6]}] Join complete.")
        return True

    async def graceful_exit(self):
        print(f"[{self.id[:6]}] Initiating Graceful Exit...")
        tasks = []

        # 1. Notify Backpointers
        for b_id, b_addr in self.backpointers.items():
            p = self._get_shared_prefix_len(b_id, self.id)
            replacement = self._find_replacement_at_level(p, excluded_id=b_id)
            client = TapestryClient(b_addr)
            tasks.append(client.notify_leave(self.id, replacement))
        
        # 2. Object Migration
        all_objects = list(self.local_objects.items())
        for object_id, entries in all_objects:
            for entry in entries:
                pointer = entry['pointer']
                if pointer.server_addr.id == self.id:
                    next_hop = self._next_hop(object_id)
                    if next_hop:
                        tasks.append(TapestryClient(next_hop).unpublish_object(pointer))
                else:
                    new_root_addr = self._next_hop(object_id, excluded_ids=[self.id])
                    if new_root_addr:
                        tasks.append(TapestryClient(new_root_addr).publish_object(pointer))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
            
        await asyncio.sleep(1) 
        print(f"[{self.id[:6]}] Exit complete.")

    async def fetch_file(self, object_id):
        """
        Smart Fetch: Checks L1 Cache -> L2 Cache -> Network Lookup.
        Uses existing TapestryClient utilities for network calls.
        """
        # --- LAYER 1: Content Cache (RAM - Instant) ---
        content = self.cache.get_content(object_id)
        if content:
            return content

        # --- LAYER 2: Location Cache (Direct IP - Fast) ---
        cached_addr = self.cache.get_location(object_id)
        if cached_addr:
            try:
                # OPTIMISTIC: Try direct connection using existing utility
                # We reuse the generated gRPC client logic
                direct_client = TapestryClient(cached_addr)
                
                # reusing the server's existing FetchObject RPC
                resp = await direct_client.fetch_object(object_id)
                
                if resp.found:
                    self.cache.put_content(object_id, resp.content)
                    return resp.content
            except Exception:
                # Node dead or network error - Invalidate and Fallback
                self.cache.invalidate_location(object_id)

        # --- LAYER 3: Standard Tapestry Routing (Network - Slow) ---
        
        # 1. Use existing logic to find the entry point in the mesh
        next_hop = self._next_hop(object_id)
        start_node = next_hop if next_hop else self.get_address_pb()
        
        # 2. Use existing Client to route request to the object's root
        client = TapestryClient(start_node)
        route_resp = await client.route_to_object(self.get_address_pb(), object_id)
        
        if route_resp and route_resp.found:
            server_addr = route_resp.server_addr
            
            # Update L2 Cache (We found the location!)
            self.cache.put_location(object_id, server_addr)
            
            # 3. Fetch actual content from the server found
            final_client = TapestryClient(server_addr)
            fetch_resp = await final_client.fetch_object(object_id)
            
            if fetch_resp.found:
                self.cache.put_content(object_id, fetch_resp.content)
                return fetch_resp.content
        
        return None


class TapestryServicer(tapestry_pb2_grpc.TapestryNodeServicer):
    def __init__(self, node: TapestryNode):
        self.node = node

    async def RouteToNode(self, request, context):
        destination = request.destination_id
        if destination == self.node.id:
            return tapestry_pb2.StatusResponse(success=True, message="Message delivered.")
        
        dead_nodes = []
        for _ in range(3):
            next_hop_address = self.node._next_hop(destination, excluded_ids=dead_nodes)
            if next_hop_address is None:
                return tapestry_pb2.StatusResponse(success=True, message="Message delivered (Surrogate).")
                
            next_hop_client = TapestryClient(next_hop_address)
            response = await next_hop_client.route_message(request.sender, destination, request.payload)
            if response and response.success:
                return response
            else:
                dead_nodes.append(next_hop_address.id)
        return tapestry_pb2.StatusResponse(success=False, message="Routing failed after retries.")

    async def PublishObject(self, request, context):
        oid = request.pointer.object_id
        current_level = self.node._get_shared_prefix_len(self.node.id, oid)
        self.node.store_object_pointer(request.pointer, current_level)
        
        if current_level >= GUID_LENGTH:
             return tapestry_pb2.StatusResponse(success=True, message="Object rooted (Max Level).")

        next_hop_address = self.node._next_hop(oid)
        if next_hop_address is None: 
            return tapestry_pb2.StatusResponse(success=True, message="Object rooted (Surrogate).")

        return await TapestryClient(next_hop_address).publish_object(request.pointer)

    async def UnpublishObject(self, request, context):
        pointer = request.pointer
        oid = pointer.object_id
        if oid in self.node.local_objects:
            self.node.local_objects[oid] = [
                e for e in self.node.local_objects[oid] 
                if e['pointer'].server_addr.id != pointer.server_addr.id
            ]
            if not self.node.local_objects[oid]:
                del self.node.local_objects[oid]

        next_hop = self.node._next_hop(oid)
        if next_hop is None:
            return tapestry_pb2.StatusResponse(success=True, message="Reached Root.")

        return await TapestryClient(next_hop).unpublish_object(pointer)

    async def RouteToObject(self, request, context):
        oid = request.object_id
        if oid in self.node.local_objects:
            ptr = self.node.local_objects[oid][0]['pointer']
            return tapestry_pb2.ObjectResponse(found=True, server_addr=ptr.server_addr)

        next_hop = self.node._next_hop(oid)
        if next_hop is None:
            return tapestry_pb2.ObjectResponse(found=False, message="Object not found at Root.")
        if context.done():
                return tapestry_pb2.ObjectResponse(found=False, message="Request Cancelled")
        return await TapestryClient(next_hop).route_to_object(request.client_addr, oid)

    async def FetchObject(self, request, context):
        oid = request.object_id
        if oid in self.node.local_objects:
            for entry in self.node.local_objects[oid]:
                if 'content' in entry:
                    return tapestry_pb2.FetchResponse(found=True, content=entry['content'])
        return tapestry_pb2.FetchResponse(found=False, message="Content not found.")

    async def AddBackpointer(self, request, context):
        self.node.backpointers[request.sender.id] = request.sender
        return tapestry_pb2.StatusResponse(success=True)

    async def NotifyLeave(self, request, context):
        lid = request.node_id
        rep = request.replacement
        if lid in self.node.backpointers:
            del self.node.backpointers[lid]
        
        for l in range(LEVELS):
            for d in range(BASE):
                neighbor = self.node.neighbor_map[l][d]
                if neighbor and neighbor.id == lid:
                    if rep and rep.id:
                        self.node.neighbor_map[l][d] = rep
                    else:
                        self.node.neighbor_map[l][d] = None
        return tapestry_pb2.StatusResponse(success=True, message="Node removed/replaced.")

    async def FindSurrogate(self, request, context):
        next_hop = self.node._next_hop(request.target_id)
        if next_hop:
            return await TapestryClient(next_hop).find_surrogate(request.target_id)
        return tapestry_pb2.FindSurrogateResponse(surrogate=self.node.get_address_pb())

    async def FetchRoutingTable(self, request, context):
        l = request.level
        neighbors = []
        if 0 <= l < LEVELS:
            for n in self.node.neighbor_map[l]:
                if n: neighbors.append(n)
        return tapestry_pb2.FetchRoutingTableResponse(neighbors=neighbors)

    async def TransferObject(self, request, context):
        oid = request.pointer.object_id
        lvl = self.node._get_shared_prefix_len(self.node.id, oid)
        self.node.store_object_pointer(request.pointer, lvl)
        return tapestry_pb2.StatusResponse(success=True)

    # --- [FIX] Updated Multicast Handlers ---
    async def InitiateMulticast(self, request, context):
        new_node = request.new_node
        p = self.node._get_shared_prefix_len(self.node.id, new_node.id)
        # Use Await to ensure acknowledgment
        await self._handle_multicast_logic(new_node, p, request.holes)
        return tapestry_pb2.StatusResponse(success=True)

    async def HandleMulticast(self, request, context):
        # Use Await to ensure acknowledgment
        await self._handle_multicast_logic(request.new_node, request.prefix_length, request.holes)
        return tapestry_pb2.StatusResponse(success=True)

    async def _handle_multicast_logic(self, new_node, prefix_len, holes=None):
        if holes is None: holes = []

        # 1. Add to own table (Update local state)
        await self.node.add_neighbor_and_register(new_node)
        
        # 2. [Component B] Object Transfer (Redistribution)
        # Check if we should move any object pointers TO the new node
        await self.node.check_transfer_opportunity(new_node)

        # 3. [Component A] Hole Filling
        # If we have neighbors that fill the new node's holes, tell the new node!
        if holes:
            new_node_client = TapestryClient(new_node)
            for encoded_hole in holes:
                h_level = encoded_hole // BASE
                h_digit = encoded_hole % BASE
                
                potential_neighbor = self.node.neighbor_map[h_level][h_digit]
                if potential_neighbor:
                    # Fire-and-forget the suggestion to avoid deadlock, but this
                    # helps the new node build its table.
                    asyncio.create_task(
                        new_node_client.suggest_neighbor(potential_neighbor, h_level, h_digit)
                    )

        # 4. [Component A] Forward "Acknowledged" Multicast
        tasks = []
        for level in range(prefix_len, GUID_LENGTH):
            for digit in range(BASE):
                neighbor = self.node.neighbor_map[level][digit]
                if neighbor and neighbor.id != self.node.id:
                    # Check prefix match for multicast tree constraint
                    p_neighbor = self.node._get_shared_prefix_len(neighbor.id, new_node.id)
                    if p_neighbor >= prefix_len:
                        client = TapestryClient(neighbor)
                        tasks.append(client.send_multicast(new_node, prefix_len, holes))
        
        if tasks: 
            await asyncio.gather(*tasks, return_exceptions=True)

    # --- [FIX] Suggest Neighbor Handler ---
    async def SuggestNeighbor(self, request, context):
        """Received a suggestion to fill a routing table hole."""
        neighbor = request.neighbor
        await self.node.add_neighbor_and_register(neighbor)
        return tapestry_pb2.StatusResponse(success=True)

async def serve(host, port):
    tapestry_node = TapestryNode(host, port)
    server_options = [
        ('grpc.max_send_message_length', 50 * 1024 * 1024),
        ('grpc.max_receive_message_length', 50 * 1024 * 1024),
        ('grpc.so_reuseport', 1),
        ('grpc.keepalive_time_ms', 10000),
        ('grpc.keepalive_timeout_ms', 5000),
        ('grpc.http2.min_time_between_pings_ms', 10000),
    ]
    server = grpc.aio.server(options=server_options)
    tapestry_pb2_grpc.add_TapestryNodeServicer_to_server(
        TapestryServicer(tapestry_node), server
    )
    server.add_insecure_port(f'{host}:{port}')
    await server.start()
    await server.wait_for_termination()

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=50001)
    args = parser.parse_args()
    try:
        asyncio.run(serve('127.0.0.1', args.port))
    except KeyboardInterrupt:
        print("Server shut down.")