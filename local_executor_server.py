import os
import asyncio
import json
from typing import Dict, Any, List, Union
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from motor.motor_asyncio import AsyncIOMotorClient

# --- CONFIGURATION AND SETUP ---

# 1. MongoDB Connection URI (MUST be set as an environment variable)
MONGO_URI = os.getenv("MONGO_URI")
if not MONGO_URI:
    print("FATAL: MONGO_URI environment variable is not set.")
    exit(1)

# Database and Collection names
DATABASE_NAME = "shopify_keypad_prod"
COLLECTION_NAME = "keypad_order_number"

# Initialize FastAPI App
app = FastAPI(
    title="PIN Validation Service (Client Script Execution)",
    description="Validates PINs and triggers script execution on the client's local server via WebSocket command, using Location IDs for routing.",
    version="3.0.1" 
)

# --- CRITICAL FIX: CORS Configuration for WebSocket Handshake ---
origins = ["*"] 

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"], 
    allow_headers=["*"], 
)
# -----------------------------------------------------------------

class ExecutorPool:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, websocket: WebSocket, location_id: str):
        await websocket.accept()
        if location_id in self.active_connections:
            await self.active_connections[location_id].close(code=1000, reason="New connection superseded previous one.")
            print(f"Location {location_id}: Closed previous connection.")

        self.active_connections[location_id] = websocket
        print(f"Executor connected for Location: {location_id}. Total active: {len(self.active_connections)}")

    def disconnect(self, location_id: str):
        if location_id in self.active_connections:
            del self.active_connections[location_id]
            print(f"Executor disconnected for Location: {location_id}. Total active: {len(self.active_connections)}")

    async def send_command(self, location_id: str, action: str, delay: int = 0) -> bool:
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
            self.disconnect(location_id) 
            return False
            
executor_pool = ExecutorPool()

# Initialize MongoDB Client and Database handle
client: AsyncIOMotorClient = None
db: Any = None

# Pydantic model for the incoming REST request body (kept for backward compatibility)
class PinRequest(BaseModel):
    pin: str = Field(..., min_length=4, max_length=10, pattern=r"^\d+$", description="The numeric PIN to validate.")

# --- HELPER FUNCTIONS ---

async def _trigger_client_action_ws(location_id: str, action: str, delay: int = 0) -> bool:
    return await executor_pool.send_command(location_id, action, delay)


async def _validate_pin_in_db(pin_code_str: str) -> bool:
    if db is None:
        return False
    if not (pin_code_str.isdigit() and 4 <= len(pin_code_str) <= 10):
        return False

    collection = db[COLLECTION_NAME]
    try:
        pin_to_validate_int: Union[int, None] = int(pin_code_str)
    except ValueError:
        pin_to_validate_int = None 

    search_values: List[Union[str, int]] = [pin_code_str]
    if pin_to_validate_int is not None:
        search_values.append(pin_to_validate_int)

    document = await collection.find_one({"order_number": {"$in": search_values}}) 

    if document:
        print(f"Validation SUCCESS for PIN: {pin_code_str}")
        return True
    else:
        print(f"Validation FAILURE for PIN: {pin_code_str}")
        return False


# --- LIFESPAN EVENTS (Connect/Disconnect MongoDB) ---

@app.on_event("startup")
async def startup_db_client():
    global client, db
    print("Attempting to connect to MongoDB Atlas...")
    try:
        client = AsyncIOMotorClient(MONGO_URI)
        await client.admin.command('ping') 
        db = client[DATABASE_NAME]
        print(f"Successfully connected to database: '{DATABASE_NAME}'")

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
        raise Exception("Failed to connect to MongoDB. Check MONGO_URI and network settings.")


@app.on_event("shutdown")
async def shutdown_db_client():
    global client
    if client:
        client.close()
        print("MongoDB connection closed.")


# --- WebSocket Endpoint for Local Client Listener ---

@app.websocket("/ws/client_executor")
async def client_executor_websocket(
    websocket: WebSocket, 
    # CRITICAL: This required query parameter must be present in the URL
    location_id: str = Query(..., min_length=1, max_length=50, description="Unique identifier for the physical location.") 
):
    try:
        await executor_pool.connect(websocket, location_id)
        while True:
            # We listen for any message here. The mere act of receiving resets the server's idle timeout.
            data = await websocket.receive_text()
            
            # --- NEW: Check for Heartbeat to maintain connection ---
            try:
                message = json.loads(data)
                if message.get("action") == "heartbeat":
                    # Receiving the heartbeat resets the Heroku idle timer for this connection.
                    continue 
            except json.JSONDecodeError:
                # Ignore non-JSON or unexpected messages.
                continue
            # -----------------------------------------------------
            
    except WebSocketDisconnect:
        print(f"Executor client for Location {location_id} disconnected.")
    except Exception as e:
        print(f"Unexpected error with executor client for Location {location_id}: {e}")
    finally:
        executor_pool.disconnect(location_id)


# --- WebSocket Endpoint for Web Client (Keypad) ---
@app.websocket("/ws/pin_access")
async def pin_access_websocket(
    websocket: WebSocket,
    # CRITICAL: This required query parameter must be present in the URL
    location_id: str = Query(..., min_length=1, max_length=50, description="Unique identifier for the target physical location.")
):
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
                # 1. Trigger UNLOCK command
                unlock_success = await _trigger_client_action_ws(location_id, action="unlock")

                if unlock_success:
                    await websocket.send_json({"status": "True", "message": "Access Granted. UNLOCK command sent."})
                else:
                    await websocket.send_json({"status": "Error", "message": f"Validation Success, but UNLOCK command failed. Executor for Location {location_id} not connected."})
                    continue 

                # 2. Server-side countdown
                lock_time = 30
                for i in range(lock_time, 0, -5): 
                    await websocket.send_json({
                        "status": "Countdown", 
                        "time": i,
                        "message": f"Locking in {i} seconds..."
                    })
                    await asyncio.sleep(5)
                
                await websocket.send_json({
                    "status": "Countdown", 
                    "time": 0,
                    "message": "Sending lock command to client..."
                })

                # 3. Trigger LOCK command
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
            await websocket.close()
        except RuntimeError:
            pass
