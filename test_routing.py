import asyncio
import sys
import os

# Add project root to path for imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '.')))

from tapestry_node.tapestry_client import TapestryClient
from tapestry_node.tapestry_node import TapestryNode # We use this for the add_neighbor_and_register logic
from tapestry_node import tapestry_pb2

# --- CONFIGURATION (UPDATE THESE GUIDS AND PORTS) ---
# IMPORTANT: You must replace the placeholder GUIDs with the actual 40-character 
# GUIDs outputted by Node 1 (T1) and Node 2 (T2) when they start.
NODE1_GUID = "8836772ccb6263c2609e87c5d543e53b346aeb4d" # Replace with GUID from Terminal 1
NODE2_GUID = "61f6f62ef0219da0d5c9e4dcfe62e56a7f2dd781" # Replace with GUID from Terminal 2
NODE1_PORT = 50001
NODE2_PORT = 50002
HOST = '127.0.0.1'
# ---------------------------------------------------

async def run_routing_test():
    # 1. Define Node Addresses (Protobuf Messages)
    node1_addr = tapestry_pb2.NodeAddress(id=NODE1_GUID, host=HOST, port=NODE1_PORT)
    node2_addr = tapestry_pb2.NodeAddress(id=NODE2_GUID, host=HOST, port=NODE2_PORT)
    print(node1_addr,"\n", node2_addr)
    # 2. Bootstrapping: Set up Node 2's routing table locally
    # We create a temporary, non-serving TapestryNode instance to run the 
    # add_neighbor_and_register logic, which simulates Node 2 knowing about Node 1.
    router_node = TapestryNode(HOST, NODE2_PORT)
    router_node.id = NODE2_GUID 
    await router_node.add_neighbor_and_register(node1_addr) # This prints the routing slot (e.g., map[0][9])

    # 3. Create a Client Stub to initiate the RPC to Node 2
    # The call starts by connecting to Node 2 (the router)
    client_to_node2 = TapestryClient(node2_addr) 
    
    print(f"\n--- Initiating Routing from Node {NODE2_GUID[:6]} to Node {NODE1_GUID[:6]} ---")
    
    # 4. Perform the ROUTETONODE RPC
    # Node 2 will receive the message, look up the next hop, and forward it.
    response = await client_to_node2.route_message(
        sender_addr=node2_addr, 
        destination_id=NODE1_GUID,
        payload="Endaro Mahanubavulu Andiriki Vandanam"
    )
    
    # 5. Check Results
    print(f"\n[TEST RESULT] Route Status: {'SUCCESS' if response.success else 'FAILURE'}")
    print(f"Message from Final Hop: {response.message}")


if __name__ == '__main__':
    print("--- Tapestry Routing Test ---")
    print(f"Verify Node 1 (Port {NODE1_PORT}) and Node 2 (Port {NODE2_PORT}) are running.")
    print("-----------------------------")
    
    # WARNING: Do not run this script until both servers are active and GUIDs are updated!
    asyncio.run(run_routing_test())