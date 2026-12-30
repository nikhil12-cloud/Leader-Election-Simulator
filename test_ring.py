
from communication import send_message
import time

HOST = "127.0.0.1"
TOTAL_NODES = 6
INITIATOR = 2


def get_status():

    print("\n===== FINAL LEADER STATUS =====")

    for node_id in range(1, TOTAL_NODES + 1):

        response = send_message(
            HOST,
            5000 + node_id,
            {
                "type": "STATUS",
                "sender": 0
            }
        )

        if response.get("status") == "SUCCESS":

            current_leader = response.get("leader")

            print(
                f"P{node_id} | Leader: "
                f"{'P' + str(current_leader) if current_leader else 'Not elected'}"
            )

        else:

            print(
                f"P{node_id} | Status: OFFLINE"
            )


def main():

    print("\n================================")
    print("       RING ALGORITHM TEST")
    print("================================")

    print(f"\nStarting election from P{INITIATOR}...")

    response = send_message(
        HOST,
        5000 + INITIATOR,
        {
            "type": "RING_START",
            "sender": INITIATOR
        }
    )

    print("\nElection response:")
    print(response)

    if response.get("status") != "SUCCESS":

        print("Could not start election.")
        return

    print("\nWaiting for ring election to complete...")

    # Allow processes to circulate the election message
    # and announce the coordinator.
    for attempt in range(15):

        time.sleep(1)

        status_response = send_message(
            HOST,
            5000 + INITIATOR,
            {
                "type": "STATUS",
                "sender": 0
            }
        )

        if status_response.get("leader") is not None:

            print("\nCoordinator announcement received.")

            break

    get_status()


if __name__ == "__main__":

    main()
