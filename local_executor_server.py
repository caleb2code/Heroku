import os
import asyncio
import json
from typing import Dict, Any, List, Union
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware # <-- NEW IMPORT
from pydantic import BaseModel, Field
from motor.motor_asyncio import AsyncIOMotorClient

# --- CONFIGURATION AND SETUP ---

# 1. MongoDB Connection URI (MUST be set as an environment variable)
MONGO_URI = os.getenv("MONGO_URI")
if not MONGO_URI:
    # Raise an error if the connection string is missing
    print("FATAL: MONGO_URI environment variable is not set.")
    exit(1)

# Database and Collection names
DATABASE_NAME = "shopdev24"
COLLECTION_NAME = "shopify"

# --- LOCATION-BASED ROUTING: IP Overrides are now obsolete ---
# The system now uses a unique 'location_id' passed via WebSocket query parameters
# to match the Keypad frontend to the Executor backend.
# ----------------------------------------

# --- NEW: WebSocket Connection Manager (Executor Pool) ---

class ExecutorPool:
    """
    Manages active WebSocket connections from local client executors, keyed by location_id.
    
    The connection is mapped as: { 'location_id': WebSocket_Object }
    """
    def __init__(self):
        # Maps location_id (e.g., 'warehouse-3') to the active WebSocket connection object
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, websocket: WebSocket, location_id: str):
        """Adds a new client executor connection using location_id."""
        await websocket.accept()
        
        # Disconnect any existing executor for this location (prevents zombie connections)
        if location_id in self.active_connections:
            await self.active_connections[location_id].close(code=1000, reason="New connection superseded previous one.")
            print(f"Location {location_id}: Closed previous connection.")

        self.active_connections[location_id] = websocket
        print(f"Executor connected for Location: {location_id}. Total active: {len(self.active_connections)}")

    def disconnect(self, location_id: str):
        """Removes a client executor connection."""
        if location_id in self.active_connections:
            del self.active_connections[location_id]
            print(f"Executor disconnected for Location: {location_id}. Total active: {len(self.active_connections)}")

    async def send_command(self, location_id: str, action: str, delay: int = 0) -> bool:
        """Sends a command to the specified client executor using location_id."""
        websocket = self.active_connections.get(location_id)
        if websocket is None:
            print(f"ERROR: No active executor found for Location: {location_id}")
            return False
        
        command = {"action": action, "delay": delay}
        try:
            await websocket.send_text(json.dumps(command))
            print(f"Command '{action}' sent to executor for Location {location_id}")
            return True
        except Exception as e:
            print(f"Error sending command to Location {location_id}: {e}")
            self.disconnect(location_id) # Assume connection failed and disconnect
            return False

# Global instance of the connection manager
executor_pool = ExecutorPool()

# Initialize FastAPI App
app = FastAPI(
    title="PIN Validation Service (Client Script Execution)",
    description="Validates PINs and triggers script execution on the client's local server via WebSocket command, using Location IDs for routing.",
    version="3.0.0" # Updated version for Location ID approach
)

# --- NEW: CORS Configuration ---
# Add CORS middleware to allow the WebSocket handshake from any origin.
# This is necessary because the frontend (client) is running on a different domain/port 
# than the Heroku server. Allowing all is simple for development/Canvas.
origins = ["*"] # Allow all origins for simplicity

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"], # Allow all methods
    allow_headers=["*"], # Allow all headers
)
# -----------------------------

# Initialize MongoDB Client and Database handle
client: AsyncIOMotorClient = None
db: Any = None

# Pydantic model for the incoming REST request body (kept for backward compatibility)
class PinRequest(BaseModel):
    """Defines the structure for the incoming request body."""
    # Allows 4 to 10 digits
    pin: str = Field(
        ..., 
        min_length=4, 
        max_length=10, 
        pattern=r"^\d+$", # Ensures only numeric digits (length handled by min/max_length)
        description="The numeric PIN to validate (must be between 4 and 10 digits)."
    )

# --- HELPER FUNCTIONS ---

async def _trigger_client_action_ws(location_id: str, action: str, delay: int = 0) -> bool:
    """
    Sends a command via WebSocket to the client's local executor listener.
    Uses location_id for routing.
    """
    return await executor_pool.send_command(location_id, action, delay)


async def _validate_pin_in_db(pin_code_str: str) -> bool:
    """
    Performs the database query to validate the PIN against mixed string/integer types.
    """
    if db is None:
        print("Database connection not available during validation attempt.")
        return False

    # Perform basic PIN length/numeric validation here since Pydantic does not handle WS input
    if not (pin_code_str.isdigit() and 4 <= len(pin_code_str) <= 10):
        print(f"Validation FAILURE: Invalid format/length for PIN: {pin_code_str}")
        return False

    collection = db[COLLECTION_NAME]
    
    # 1. Prepare search values, including string and integer representations
    try:
        pin_to_validate_int: Union[int, None] = int(pin_code_str)
    except ValueError:
        pin_to_validate_int = None 

    search_values: List[Union[str, int]] = [pin_code_str]
    if pin_to_validate_int is not None:
        search_values.append(pin_to_validate_int)

    # 2. Use MongoDB $in query
    document = await collection.find_one({"order_number": {"$in": search_values}}) 

    if document:
        print(f"Validation SUCCESS for PIN: {pin_code_str} (Type matched: {type(document['order_number']).__name__})")
        return True
    else:
        print(f"Validation FAILURE for PIN: {pin_code_str}")
        return False


# --- LIFESPAN EVENTS (Connect/Disconnect MongoDB) ---

@app.on_event("startup")
async def startup_db_client():
    """Connects to the MongoDB client and initializes the DB/Collection."""
    global client, db
    print("Attempting to connect to MongoDB Atlas...")
    try:
        client = AsyncIOMotorClient(MONGO_URI)
        await client.admin.command('ping')  # Test the connection
        db = client[DATABASE_NAME]
        print(f"Successfully connected to database: '{DATABASE_NAME}'")

        # --- Mock Data Insertion (For initial setup/testing) ---
        collection = db[COLLECTION_NAME]
        
        if await collection.count_documents({}) == 0:
            print(f"Collection '{COLLECTION_NAME}' (in {DATABASE_NAME}) is empty. Inserting test PINs...")
            await collection.insert_many([
                {"order_number": "1234", "user_id": "user_a_string"},  # Stored as String
                {"order_number": 987654, "user_id": "user_b_integer"}, # Stored as Integer
                {"order_number": "0000", "user_id": "user_c_string"},
            ])
            print("Test PINs inserted: 1234 (str), 987654 (int), 0000 (str)")

    except Exception as e:
        print(f"Could not connect to MongoDB: {e}")
        # Re-raise the exception to stop the application startup if the DB connection fails
        raise Exception("Failed to connect to MongoDB. Check MONGO_URI and network settings.")


@app.on_event("shutdown")
async def shutdown_db_client():
    """Closes the MongoDB connection."""
    global client
    if client:
        client.close()
        print("MongoDB connection closed.")


# --- NEW: WebSocket Endpoint for Local Client Listener ---

@app.websocket("/ws/client_executor")
async def client_executor_websocket(
    websocket: WebSocket, 
    location_id: str = Query(..., min_length=1, max_length=50, description="Unique identifier for the physical location.")
):
    """
    Endpoint for the local client executor to connect and LISTEN for commands, 
    identified by a unique location_id in the query string.
    """
    try:
        await executor_pool.connect(websocket, location_id)
        
        # Keep the connection open indefinitely, ignoring incoming messages
        while True:
            # We must await receive_text() to detect disconnects
            await websocket.receive_text() 
            
    except WebSocketDisconnect:
        print(f"Executor client for Location {location_id} disconnected.")
    except Exception as e:
        print(f"Unexpected error with executor client for Location {location_id}: {e}")
    finally:
        executor_pool.disconnect(location_id)


# 2. WebSocket Endpoint (New for the web client)
@app.websocket("/ws/pin_access")
async def pin_access_websocket(
    websocket: WebSocket,
    location_id: str = Query(..., min_length=1, max_length=50, description="Unique identifier for the target physical location.")
):
    """
    WebSocket endpoint for real-time PIN validation and script execution control,
    using the location_id to target the correct local executor.
    """
    await websocket.accept()
    
    print(f"PIN client established for Location: {location_id}")
    
    try:
        while True:
            data = await websocket.receive_text()
            pin_code = data.strip()

            if not pin_code:
                await websocket.send_json({"status": "False", "message": "No PIN provided."})
                continue
                
            is_valid = await _validate_pin_in_db(pin_code)

            if is_valid:
                # Use location_id to trigger UNLOCK command via WebSocket
                unlock_success = await _trigger_client_action_ws(location_id, action="unlock")

                if unlock_success:
                    await websocket.send_json({"status": "True", "message": "Access Granted. UNLOCK command sent."})
                else:
                    await websocket.send_json({"status": "Error", "message": f"Validation Success, but UNLOCK command failed. Executor for Location {location_id} not connected."})
                    continue # Skip lock sequence if unlock failed

                # 2. Server-side countdown and updates
                lock_time = 30
                for i in range(lock_time, 0, -5): # Update client every 5 seconds
                    await websocket.send_json({
                        "status": "Countdown", 
                        "time": i,
                        "message": f"Locking in {i} seconds..."
                    })
                    await asyncio.sleep(5)
                
                # Send final update before lock
                await websocket.send_json({
                    "status": "Countdown", 
                    "time": 0,
                    "message": "Sending lock command to client..."
                })

                # 3. Trigger LOCK command on the client's local server
                lock_success = await _trigger_client_action_ws(location_id, action="lock")

                # 4. Notify client of final relock status
                if lock_success:
                    await websocket.send_json({"status": "Relock", "message": "System re-locked. Ready."})
                else:
                    await websocket.send_json({"status": "Error", "message": f"Lock command failed. Executor for Location {location_id} disconnected."})

            else:
                # Validation Failed
                await websocket.send_json({"status": "False", "message": "Validation Failed. Try again."})

    except WebSocketDisconnect:
        print(f"PIN client for Location {location_id} disconnected.")
    except Exception as e:
        print(f"An error occurred in the PIN WebSocket connection for Location {location_id}: {e}")
    finally:
        try:
            # Clean up the PIN client connection
            await websocket.close()
        except RuntimeError:
            pass
