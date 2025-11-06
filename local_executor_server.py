import os
import asyncio
import httpx
from typing import Dict, Any, List, Union
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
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

# The port used by the local executor server on the client machine
CLIENT_EXECUTOR_PORT = 8001

# --- STATIC IP OVERRIDE CONFIGURATION ---
# This dictionary allows the server to force script execution to a specific IP 
# address, overriding the dynamically learned IP for certain known clients.
# Format: { 'Client_Browser_IP': 'Target_Executor_IP' }
STATIC_IP_OVERRIDES = {
    # If client (browser) connects from 10.0.1.137, force the script execution 
    # command to go to the executor server running at 10.0.1.138.
    "10.0.1.137": "10.0.1.138",
    "10.0.1.57": "10.0.1.138",
    # Add any other static clients here
}
# ----------------------------------------

# Initialize FastAPI App
app = FastAPI(
    title="PIN Validation Service (Client Script Execution)",
    description="Validates PINs and triggers script execution on the client's local server via HTTP.",
    version="1.6.2" # Version updated with specific static override applied
)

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

async def _trigger_client_action(target_url: str, action: str, delay: int = 0):
    """
    Sends an HTTP POST request to the client's local executor server 
    to trigger a local script execution (unlock.py or lock.py).
    
    Args:
        target_url: The full HTTP URL of the client's executor endpoint.
        action: The script action to perform ("unlock" or "lock").
    """
    payload = {"action": action, "delay": delay}
    
    # Use httpx.AsyncClient for asynchronous HTTP requests
    async with httpx.AsyncClient(timeout=5.0) as http_client:
        try:
            print(f"Triggering client action: {action} on {target_url}")
            response = await http_client.post(
                target_url,
                json=payload
            )
            response.raise_for_status() # Raise exception for bad status codes (4xx or 5xx)
            print(f"Client action '{action}' successful. Response: {response.json()}")
            return True, response.json()
        except httpx.HTTPError as e:
            error_msg = f"HTTP Error communicating with client executor server ({target_url}): {e}"
            print(f"ERROR: {error_msg}")
            return False, {"error": error_msg}
        except Exception as e:
            error_msg = f"Unexpected Error triggering client action: {e}"
            print(f"ERROR: {error_msg}")
            return False, {"error": error_msg}


async def _validate_pin_in_db(pin_code_str: str) -> bool:
    """
    Performs the database query to validate the PIN against mixed string/integer types.
    """
    # FIX: Changed implicit boolean check (if not db:) to explicit None check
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
    # NOTE: The provided data uses "pin_code" key in the mock data, 
    # but the query uses "order_number". Assuming "order_number" is correct 
    # for the live database based on the query structure.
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
            # NOTE: Updated keys from 'pin_code' to 'order_number' to match the query in _validate_pin_in_db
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


# --- API ENDPOINTS ---

# 1. REST Endpoint (kept for backward compatibility)
@app.post("/validate_pin", response_model=Dict[str, bool])
async def validate_pin_rest(request: PinRequest):
    """
    Validates a PIN via a traditional REST POST request.
    """
    is_valid = await _validate_pin_in_db(request.pin)
    return {"valid": is_valid}


# 2. WebSocket Endpoint (New for the web client)
@app.websocket("/ws/pin_access")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for real-time PIN validation and script execution control.
    """
    await websocket.accept()
    
    # DYNAMIC IP RESOLUTION: Get the client's IP from the WebSocket connection
    client_host = websocket.client.host
    
    # HYBRID LOGIC: Check for a static override first
    # If the client_host is found in the STATIC_IP_OVERRIDES map, use the mapped IP (e.g., 10.0.1.138).
    # Otherwise, use the client_host directly (dynamic behavior).
    target_host = STATIC_IP_OVERRIDES.get(client_host, client_host)
    
    client_executor_url = f"http://{target_host}:{CLIENT_EXECUTOR_PORT}/execute_action"
    
    print(f"WebSocket connection established with client: {client_host}.")
    print(f"Target Executor URL (Hybrid Resolution): {client_executor_url}")
    
    try:
        while True:
            data = await websocket.receive_text()
            pin_code = data.strip()

            if not pin_code:
                await websocket.send_json({"status": "False", "message": "No PIN provided."})
                continue
                
            is_valid = await _validate_pin_in_db(pin_code)

            if is_valid:
                # 1. Notify client of success and trigger UNLOCK action on the client's local server
                success, response_data = await _trigger_client_action(client_executor_url, action="unlock")

                if success:
                    await websocket.send_json({"status": "True", "message": "Access Granted. UNLOCK executed."})
                else:
                    await websocket.send_json({"status": "Error", "message": f"Validation Success, but UNLOCK failed: {response_data.get('error', 'Unknown Error')}"})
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
                    "message": "Executing lock script on client..."
                })

                # 3. Trigger LOCK action on the client's local server
                lock_success, lock_response_data = await _trigger_client_action(client_executor_url, action="lock")

                # 4. Notify client of final relock status
                if lock_success:
                    await websocket.send_json({"status": "Relock", "message": "System re-locked. Ready."})
                else:
                    await websocket.send_json({"status": "Error", "message": f"Lock action failed: {lock_response_data.get('error', 'Unknown Error')}"})

            else:
                # Validation Failed
                await websocket.send_json({"status": "False", "message": "Validation Failed. Try again."})

    except WebSocketDisconnect:
        print(f"WebSocket connection closed by client {client_host}.")
    except Exception as e:
        print(f"An error occurred in the WebSocket connection with {client_host}: {e}")
    finally:
        try:
            await websocket.close()
        except RuntimeError:
            pass
