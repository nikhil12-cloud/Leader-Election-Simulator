
import os
import sys
import socket
import threading
import time

from communication import (
    receive_message,
    send_message,
    send_response
)

from heartbeat import HeartbeatMonitor


# =====================================================
# GLOBAL CONFIGURATION
# =====================================================

PROCESS_ID = 0
PORT = 0

HOST = "127.0.0.1"
TOTAL_NODES = 6

leader_id = None

ELECTION_ALGORITHM = "BULLY"

heartbeat_monitor = None

# Election synchronization
election_lock = threading.Lock()
election_running = False

# Coordinator synchronization
state_lock = threading.RLock()


# =====================================================
# COMMON COORDINATOR ANNOUNCEMENT
# =====================================================

def broadcast_coordinator(new_leader, algorithm=None):

    global leader_id, ELECTION_ALGORITHM

    if algorithm is not None:
        ELECTION_ALGORITHM = algorithm

    with state_lock:
        leader_id = new_leader

    print(
        f"\n[P{PROCESS_ID}] NEW COORDINATOR: P{new_leader}",
        flush=True
    )

    for node_id in range(1, TOTAL_NODES + 1):

        if node_id == PROCESS_ID:
            continue

        response = send_message(
            HOST,
            5000 + node_id,
            {
                "type": "COORDINATOR",
                "sender": PROCESS_ID,
                "leader": new_leader,
                "algorithm": ELECTION_ALGORITHM
            }
        )

        if response.get("status") == "SUCCESS":

            print(
                f"[P{PROCESS_ID}] "
                f"Coordinator announced to P{node_id}",
                flush=True
            )


# =====================================================
# BULLY ALGORITHM
# =====================================================

def start_election():

    global election_running, ELECTION_ALGORITHM

    with election_lock:

        if election_running:
            print(
                f"[P{PROCESS_ID}] Election already running.",
                flush=True
            )
            return

        election_running = True

    ELECTION_ALGORITHM = "BULLY"

    try:

        print(
            f"\n[P{PROCESS_ID}] BULLY ELECTION STARTED",
            flush=True
        )

        higher_process_found = False

        for node_id in range(
            PROCESS_ID + 1,
            TOTAL_NODES + 1
        ):

            print(
                f"[P{PROCESS_ID}] Sending ELECTION to P{node_id}",
                flush=True
            )

            response = send_message(
                HOST,
                5000 + node_id,
                {
                    "type": "ELECTION",
                    "sender": PROCESS_ID
                }
            )

            if response.get("type") == "OK":

                higher_process_found = True

                print(
                    f"[P{PROCESS_ID}] OK received from P{node_id}",
                    flush=True
                )

        if not higher_process_found:

            print(
                f"[P{PROCESS_ID}] "
                "No higher active process found.",
                flush=True
            )

            broadcast_coordinator(
                PROCESS_ID,
                "BULLY"
            )

        else:

            print(
                f"[P{PROCESS_ID}] "
                "Waiting for higher process election.",
                flush=True
            )

    finally:

        with election_lock:
            election_running = False


# =====================================================
# RING ALGORITHM
# =====================================================

def forward_ring_election(message):

    for offset in range(1, TOTAL_NODES):

        next_id = (
            (PROCESS_ID - 1 + offset) % TOTAL_NODES
        ) + 1

        if next_id == PROCESS_ID:
            continue

        response = send_message(
            HOST,
            5000 + next_id,
            message
        )

        if response.get("status") == "SUCCESS":

            print(
                f"[P{PROCESS_ID}] "
                f"Ring message forwarded to P{next_id}",
                flush=True
            )

            return True

        print(
            f"[P{PROCESS_ID}] "
            f"P{next_id} unavailable. Checking next process.",
            flush=True
        )

    return False


def start_ring_election():

    global ELECTION_ALGORITHM, election_running

    with election_lock:

        if election_running:
            print(
                f"[P{PROCESS_ID}] Election already running.",
                flush=True
            )
            return

        election_running = True

    ELECTION_ALGORITHM = "RING"

    try:

        print(
            f"\n[P{PROCESS_ID}] RING ELECTION STARTED",
            flush=True
        )

        message = {
            "type": "RING_ELECTION",
            "initiator": PROCESS_ID,
            "visited": [PROCESS_ID]
        }

        if not forward_ring_election(message):

            broadcast_coordinator(
                PROCESS_ID,
                "RING"
            )

    finally:

        with election_lock:
            election_running = False


def process_ring_message(message):

    global ELECTION_ALGORITHM

    ELECTION_ALGORITHM = "RING"

    initiator = message["initiator"]
    visited = message["visited"]

    # Election message returned to initiator.
    if PROCESS_ID == initiator:

        new_leader = max(visited)

        print(
            f"\n[P{PROCESS_ID}] Ring election completed.",
            flush=True
        )

        print(
            f"[P{PROCESS_ID}] Visited processes: {visited}",
            flush=True
        )

        print(
            f"[P{PROCESS_ID}] Highest active ID: P{new_leader}",
            flush=True
        )

        broadcast_coordinator(
            new_leader,
            "RING"
        )

        return

    if PROCESS_ID in visited:
        return

    visited.append(PROCESS_ID)

    print(
        f"[P{PROCESS_ID}] Received ring election.",
        flush=True
    )

    print(
        f"[P{PROCESS_ID}] Election list: {visited}",
        flush=True
    )

    message["visited"] = visited

    if not forward_ring_election(message):

        new_leader = max(visited)

        print(
            f"[P{PROCESS_ID}] No further active process found.",
            flush=True
        )

        broadcast_coordinator(
            new_leader,
            "RING"
        )


# =====================================================
# AUTOMATIC FAILURE CALLBACK
# =====================================================

def on_leader_failure(failed_leader):

    global leader_id

    with state_lock:

        if leader_id != failed_leader:
            return

    print(
        f"\n[P{PROCESS_ID}] "
        f"COORDINATOR P{failed_leader} FAILED!",
        flush=True
    )

    # Only the lowest-ID active process initiates
    # the automatic election.
    for node_id in range(1, PROCESS_ID):

        response = send_message(
            HOST,
            5000 + node_id,
            {
                "type": "STATUS",
                "sender": PROCESS_ID
            }
        )

        if response.get("status") == "SUCCESS":

            print(
                f"[P{PROCESS_ID}] "
                f"P{node_id} is active. "
                "Waiting for its election.",
                flush=True
            )

            return

    print(
        f"[P{PROCESS_ID}] "
        "Starting automatic re-election...",
        flush=True
    )

    with state_lock:
        leader_id = None

    if ELECTION_ALGORITHM == "BULLY":

        print(
            f"[P{PROCESS_ID}] Using Bully Algorithm.",
            flush=True
        )

        start_election()

    elif ELECTION_ALGORITHM == "RING":

        print(
            f"[P{PROCESS_ID}] Using Ring Algorithm.",
            flush=True
        )

        start_ring_election()


# =====================================================
# CLIENT REQUEST HANDLER
# =====================================================

def handle_client(connection, address):

    global leader_id, ELECTION_ALGORITHM

    background_task = None

    try:

        message = receive_message(connection)

        message_type = message.get("type")

        sender = message.get("sender", "Unknown")

        print(
            f"\n[P{PROCESS_ID}] "
            f"Received {message_type} from {sender}",
            flush=True
        )

        # ---------------- TEST ----------------

        if message_type == "TEST":

            response = {
                "status": "SUCCESS",
                "receiver": PROCESS_ID,
                "message": "Message received successfully"
            }

        # ---------------- BULLY ----------------

        elif message_type == "ELECTION":

            ELECTION_ALGORITHM = "BULLY"

            response = {
                "status": "SUCCESS",
                "type": "OK",
                "receiver": PROCESS_ID
            }

            background_task = start_election

        # ---------------- RING START ----------------

        elif message_type == "RING_START":

            ELECTION_ALGORITHM = "RING"

            response = {
                "status": "SUCCESS",
                "receiver": PROCESS_ID,
                "message": "Ring election initiated"
            }

            background_task = start_ring_election

        # ---------------- RING MESSAGE ----------------

        elif message_type == "RING_ELECTION":

            ELECTION_ALGORITHM = "RING"

            response = {
                "status": "SUCCESS",
                "receiver": PROCESS_ID,
                "message": "Ring election message received"
            }

            background_task = (
                lambda: process_ring_message(message)
            )

        # ---------------- COORDINATOR ----------------

        elif message_type == "COORDINATOR":

            with state_lock:

                leader_id = message.get("leader")

                algorithm = message.get("algorithm")

                if algorithm in ["BULLY", "RING"]:
                    ELECTION_ALGORITHM = algorithm

            print(
                f"[P{PROCESS_ID}] "
                f"Coordinator updated: P{leader_id}",
                flush=True
            )

            response = {
                "status": "SUCCESS",
                "receiver": PROCESS_ID,
                "leader": leader_id,
                "algorithm": ELECTION_ALGORITHM
            }

        # ---------------- HEARTBEAT ----------------

        elif message_type == "HEARTBEAT":

            response = {
                "status": "SUCCESS",
                "receiver": PROCESS_ID,
                "message": "Heartbeat acknowledged"
            }

        # ---------------- STATUS ----------------

        elif message_type == "STATUS":

            response = {
                "status": "SUCCESS",
                "process_id": PROCESS_ID,
                "leader": leader_id,
                "algorithm": ELECTION_ALGORITHM
            }

        else:

            response = {
                "status": "ERROR",
                "message": "Unknown message type"
            }

        # Acknowledge before starting background election.
        send_response(connection, response)

    except Exception as error:

        print(
            f"[P{PROCESS_ID}] Request error: {error}",
            flush=True
        )

    finally:

        connection.close()

    if background_task is not None:

        threading.Thread(
            target=background_task,
            daemon=True
        ).start()


# =====================================================
# START INDIVIDUAL PROCESS
# =====================================================

def start_node(process_id, port):

    global PROCESS_ID, PORT, heartbeat_monitor

    PROCESS_ID = process_id
    PORT = port

    print("\n" + "=" * 45)
    print(f"PROCESS P{PROCESS_ID} STARTED")
    print("=" * 45)

    print(f"Operating System PID: {os.getpid()}")
    print(f"Communication Port: {PORT}")

    server = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    server.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    server.bind((HOST, PORT))

    server.listen(20)

    print(
        f"[P{PROCESS_ID}] TCP SERVER ACTIVE",
        flush=True
    )

    # Start heartbeat monitoring.
    heartbeat_monitor = HeartbeatMonitor(
        PROCESS_ID,
        lambda: leader_id,
        on_leader_failure
    )

    heartbeat_monitor.start()

    try:

        while True:

            connection, address = server.accept()

            threading.Thread(
                target=handle_client,
                args=(connection, address),
                daemon=True
            ).start()

    except KeyboardInterrupt:

        print(
            f"[P{PROCESS_ID}] Shutting down.",
            flush=True
        )

    finally:

        if heartbeat_monitor is not None:
            heartbeat_monitor.stop()

        server.close()


# =====================================================
# MAIN
# =====================================================

if __name__ == "__main__":

    process_id = int(sys.argv[1])
    port = int(sys.argv[2])

    start_node(process_id, port)
