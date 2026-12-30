
import subprocess
import sys
import time
from pathlib import Path

# Find the Python interpreter inside the virtual environment
PYTHON = sys.executable

# Find node.py in the same folder
NODE_FILE = Path(__file__).parent / "node.py"

# Store running processes
processes = {}

def start_process(process_id):

    port = 5000 + process_id

    process = subprocess.Popen(
        [
            PYTHON,
            str(NODE_FILE),
            str(process_id),
            str(port)
        ]
    )

    processes[process_id] = process

    print(f"P{process_id} launched successfully.")


def start_all_processes():

    print("\nStarting distributed processes...\n")

    for process_id in range(1, 7):
        start_process(process_id)
        time.sleep(0.5)


def show_status():

    print("\n===== PROCESS STATUS =====")

    for process_id, process in processes.items():

        if process.poll() is None:
            status = "ACTIVE"
        else:
            status = "STOPPED"

        print(
            f"P{process_id} | "
            f"OS PID: {process.pid} | "
            f"Status: {status}"
        )


def stop_process(process_id):

    if process_id not in processes:
        print("Process does not exist.")
        return

    process = processes[process_id]

    if process.poll() is None:
        process.terminate()
        process.wait(timeout=5)
        print(f"P{process_id} terminated.")
    else:
        print(f"P{process_id} is already stopped.")


if __name__ == "__main__":

    start_all_processes()

    try:
        while True:

            print("\n===== PROCESS MANAGER =====")
            print("1. Show process status")
            print("2. Stop a process")
            print("3. Exit")

            choice = input("Enter choice: ")

            if choice == "1":
                show_status()

            elif choice == "2":
                process_id = int(
                    input("Enter process ID (1-6): ")
                )
                stop_process(process_id)

            elif choice == "3":
                break

            else:
                print("Invalid choice.")

    except KeyboardInterrupt:
        print("\nShutting down...")

    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()

        for process in processes.values():
            if process.poll() is None:
                process.wait()

        print("All child processes stopped.")
