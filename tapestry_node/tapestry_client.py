import grpc.aio
from . import tapestry_pb2
from . import tapestry_pb2_grpc
import asyncio
from collections import OrderedDict

# Global LRU cache for the "Neighbor Link Layer".
_CHANNEL_CACHE = OrderedDict()
_CHANNEL_CACHE_MAX = 256

class TapestryClient:
    """
    A gRPC client that handles asynchronous communication between two Tapestry nodes.
    """
    def __init__(self, node_address: tapestry_pb2.NodeAddress):
        self.address = node_address
        self.target = f'{node_address.host}:{node_address.port}'
        
        # Timeout sufficient for local simulation/concurrency
        self.TIMEOUT = 5.0

    def _get_channel(self):
        if self.target in _CHANNEL_CACHE:
            _CHANNEL_CACHE.move_to_end(self.target)
            return _CHANNEL_CACHE[self.target]

        channel = grpc.aio.insecure_channel(self.target)
        _CHANNEL_CACHE[self.target] = channel
        while len(_CHANNEL_CACHE) > _CHANNEL_CACHE_MAX:
            _, old = _CHANNEL_CACHE.popitem(last=False)
            asyncio.create_task(old.close())
        return channel

    async def _invalidate_channel(self):
        channel = _CHANNEL_CACHE.pop(self.target, None)
        if channel is not None:
            await channel.close()

    async def _call(self, method_name, request, timeout=None):
        channel = self._get_channel()
        stub = tapestry_pb2_grpc.TapestryNodeStub(channel)
        call_timeout = self.TIMEOUT if timeout is None else timeout
        try:
            method = getattr(stub, method_name)
            return await method(request, timeout=call_timeout)
        except grpc.aio.AioRpcError:
            await self._invalidate_channel()
            return None
        except asyncio.CancelledError:
            await self._invalidate_channel()
            # Peer death / channel teardown often surfaces as CancelledError in
            # grpc.aio. Only propagate when *this* task is actually cancelling.
            task = asyncio.current_task()
            if task is not None and getattr(task, "cancelling", lambda: 0)() > 0:
                raise
            return None

    # --- Routing ---
    async def route_message(self, sender_addr, destination_id, payload):
        request = tapestry_pb2.RouteMessage(
            sender=sender_addr, destination_id=destination_id, payload=payload)
        return await self._call('RouteToNode', request)

    # --- Object Handling ---
    async def publish_object(self, pointer):
        request = tapestry_pb2.PublishRequest(pointer=pointer)
        return await self._call('PublishObject', request)

    async def route_to_object(self, client_addr, object_id):
        request = tapestry_pb2.ObjectRequest(object_id=object_id, client_addr=client_addr)
        # Specific handling for ObjectResponse return type mapping if needed
        # But _call returns the raw grpc response, which is compatible.
        return await self._call('RouteToObject', request)
        
    async def fetch_object(self, object_id):
        request = tapestry_pb2.FetchRequest(object_id=object_id)
        return await self._call('FetchObject', request)
        
    async def unpublish_object(self, pointer):
        request = tapestry_pb2.UnpublishRequest(pointer=pointer)
        return await self._call('UnpublishObject', request)

    async def transfer_object(self, pointer):
        request = tapestry_pb2.TransferObjectRequest(pointer=pointer)
        return await self._call('TransferObject', request)

    # --- Node Management ---
    async def add_backpointer(self, sender_addr):
        request = tapestry_pb2.BackpointerRequest(sender=sender_addr)
        return await self._call('AddBackpointer', request)

    async def notify_leave(self, node_id, replacement_addr=None):
        request = tapestry_pb2.LeaveNotification(node_id=node_id, replacement=replacement_addr)
        return await self._call('NotifyLeave', request)

    async def find_surrogate(self, target_id):
        request = tapestry_pb2.FindSurrogateRequest(target_id=target_id)
        return await self._call('FindSurrogate', request)

    async def fetch_routing_table(self, level):
        request = tapestry_pb2.FetchRoutingTableRequest(level=level)
        return await self._call('FetchRoutingTable', request)

    # --- [FIX] Updated Multicast Methods ---
    async def initiate_multicast(self, new_node, holes):
        """Called by the new node to start the process at the Surrogate."""
        request = tapestry_pb2.InitiateMulticastRequest(new_node=new_node, holes=holes)
        # Multicast fans out; allow longer than ordinary RPCs.
        return await self._call('InitiateMulticast', request, timeout=30.0)

    async def send_multicast(self, new_node, prefix_len, holes):
        """Called recursively to forward multicast."""
        request = tapestry_pb2.HandleMulticastRequest(
            new_node=new_node,
            prefix_length=prefix_len,
            holes=holes
        )
        return await self._call('HandleMulticast', request, timeout=30.0)

    async def suggest_neighbor(self, neighbor, level, digit):
        """Used by existing nodes to push hole-filling neighbors to the new node."""
        request = tapestry_pb2.SuggestNeighborRequest(
            neighbor=neighbor, level=level, digit=digit
        )
        return await self._call('SuggestNeighbor', request)