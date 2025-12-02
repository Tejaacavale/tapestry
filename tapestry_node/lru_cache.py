import time
import threading
from collections import OrderedDict

class DualLayerCache:
    """
    A thread-safe Dual-Layer LRU Cache for Tapestry.
    
    Supports updates via TTL on both layers.
    """
    def __init__(self, enabled=True, l1_size=10, l1_ttl=30, l2_size=100, l2_ttl=600):
        """
        Args:
            l1_ttl (int): Seconds before content is considered stale (e.g., 30s).
            l2_ttl (int): Seconds before IP location is considered stale (e.g., 10m).
        """
        self.enabled = enabled
        self.lock = threading.Lock()
        
        # Layer 1: Content Cache (RAM - heavy)
        # Key: object_id, Value: (content_bytes, timestamp)
        self.l1_cache = OrderedDict()
        self.l1_capacity = l1_size
        self.l1_ttl = l1_ttl 
        
        # Layer 2: Location Cache (Pointers - light)
        # Key: object_id, Value: (NodeAddress_pb, timestamp)
        self.l2_cache = OrderedDict()
        self.l2_capacity = l2_size
        self.l2_ttl = l2_ttl 

    def get_content(self, key):
        """Returns file data if in L1 cache and NOT expired. None otherwise."""
        if not self.enabled: return None

        with self.lock:
            if key in self.l1_cache:
                data, timestamp = self.l1_cache[key]
                
                # TTL Check (New Logic)
                if time.time() - timestamp > self.l1_ttl:
                    # Content is stale. Remove it so we fetch fresh data.
                    del self.l1_cache[key]
                    return None
                    
                self.l1_cache.move_to_end(key)
                return data
        return None

    def put_content(self, key, data):
        """Stores file data in L1 with current timestamp."""
        if not self.enabled: return

        with self.lock:
            if key in self.l1_cache:
                self.l1_cache.move_to_end(key)
            
            # Store data + timestamp
            self.l1_cache[key] = (data, time.time())
            
            # Eviction (Capacity)
            if len(self.l1_cache) > self.l1_capacity:
                self.l1_cache.popitem(last=False)

    def get_location(self, key):
        """Returns IP if in L2 cache and valid."""
        if not self.enabled: return None

        with self.lock:
            if key in self.l2_cache:
                node_addr, timestamp = self.l2_cache[key]
                
                # TTL Check
                if time.time() - timestamp > self.l2_ttl:
                    del self.l2_cache[key]
                    return None
                
                self.l2_cache.move_to_end(key)
                return node_addr
        return None

    def put_location(self, key, node_addr):
        """Stores IP in L2."""
        if not self.enabled: return

        with self.lock:
            if key in self.l2_cache:
                self.l2_cache.move_to_end(key)
            self.l2_cache[key] = (node_addr, time.time())
            
            if len(self.l2_cache) > self.l2_capacity:
                self.l2_cache.popitem(last=False)

    def invalidate_location(self, key):
        """Removes an entry from L2 (used when a node is found dead)."""
        with self.lock:
            if key in self.l2_cache:
                del self.l2_cache[key]