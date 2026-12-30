
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

import subprocess
import sys
import asyncio
import threading
import json
import os
from pathlib import Path

from communication import send_message


app = FastAPI(
    title="Leader Election Simulator",
    description="Bully and Ring Algorithm Simulation",
    version="1.0"
)


# ==========================================
# CORS CONFIGURATION
# ==========================================

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==========================================
# PROCESS CONFIGURATION
# ==========================================

TOTAL_NODES = 6
HOST = "127.0.0.1"

PYTHON = sys.executable

NODE_FILE = Path(__file__).parent / "node.py"

processes = {}

selected_algorithm = "BULLY"

manager_lock = threading.Lock()


# ==========================================
# PROCESS MANAGEMENT
# ==========================================

def start_process(process_id):

    with manager_lock:

        if process_id in processes:

            if processes[process_id].poll() is None:
                return False

        port = 5000 + process_id

        process = subprocess.Popen(
            [
                PYTHON,
                str(NODE_FILE),
                str(process_id),
                str(port)
            ],
            cwd=str(Path(__file__).parent)
        )

        processes[process_id] = process

        return True


def start_all_processes():

    started = []

    for process_id in range(1, TOTAL_NODES + 1):

        if start_process(process_id):
            started.append(process_id)

    return started


def stop_process(process_id):

    with manager_lock:

        process = processes.get(process_id)

        if process is None:
            return False

        if process.poll() is not None:
            return False

        process.terminate()
        process.wait(timeout=5)

        return True


def stop_all_processes():

    for process_id in list(processes.keys()):
        stop_process(process_id)


# ==========================================
# PROCESS STATUS
# ==========================================

def get_process_status():

    result = []

    for process_id in range(1, TOTAL_NODES + 1):

        process = processes.get(process_id)

        if process is not None and process.poll() is None:

            response = send_message(
                HOST,
                5000 + process_id,
                {
                    "type": "STATUS",
                    "sender": 0
                }
            )

            result.append({
                "id": process_id,
                "status": "ACTIVE",
                "leader": response.get("leader")
                if response.get("status") == "SUCCESS"
                else None,
                "pid": process.pid
            })

        else:

            result.append({
                "id": process_id,
                "status": "OFFLINE",
                "leader": None,
                "pid": None
            })

    return result


# ==========================================
# REST API ENDPOINTS
# ==========================================

@app.get("/")
def home():

    return {
        "message": "Leader Election Simulator Backend",
        "status": "running"
    }


@app.post("/api/simulation/start")
def start_simulation():

    started = start_all_processes()

    return {
        "message": "Simulation started",
        "started_processes": started
    }


@app.post("/api/simulation/stop")
def stop_simulation():

    stop_all_processes()

    return {
        "message": "All processes stopped"
    }


@app.get("/api/simulation/status")
def simulation_status():

    return {
        "processes": get_process_status()
    }


@app.post("/api/nodes/{process_id}/stop")
def terminate_node(process_id: int):

    if process_id < 1 or process_id > TOTAL_NODES:

        return {
            "status": "ERROR",
            "message": "Invalid process ID"
        }

    success = stop_process(process_id)

    return {
        "status": "SUCCESS" if success else "ERROR",
        "process_id": process_id
    }


@app.post("/api/election/start")
def start_election(algorithm: str = "BULLY"):

    global selected_algorithm

    algorithm = algorithm.upper()

    if algorithm not in ["BULLY", "RING"]:

        return {
            "status": "ERROR",
            "message": "Invalid algorithm"
        }

    selected_algorithm = algorithm

    response = send_message(
        HOST,
        5001,
        {
            "type": "ELECTION"
            if algorithm == "BULLY"
            else "RING_START",
            "sender": 1
        }
    )

    return {
        "algorithm": algorithm,
        "response": response
    }


@app.get("/api/metrics")
def metrics():

    processes_data = get_process_status()

    active = sum(
        1 for p in processes_data
        if p["status"] == "ACTIVE"
    )

    return {
        "total_processes": TOTAL_NODES,
        "active_processes": active,
        "offline_processes": TOTAL_NODES - active,
        "algorithm": selected_algorithm,
        "processes": processes_data
    }


# ==========================================
# WEBSOCKET
# ==========================================

@app.websocket("/ws/status")
async def websocket_status(websocket: WebSocket):

    await websocket.accept()

    try:

        while True:

            status = await asyncio.to_thread(
                get_process_status
            )

            await websocket.send_json({
                "processes": status
            })

            await asyncio.sleep(2)

    except WebSocketDisconnect:

        print("Dashboard disconnected.")


# ==========================================
# SERVER STARTUP
# ==========================================

@app.on_event("shutdown")
def shutdown_event():

    stop_all_processes()
