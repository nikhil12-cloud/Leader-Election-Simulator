
from communication import send_message
import time

print("\n================================")
print("    BULLY ALGORITHM TEST")
print("================================")

print("\nStarting election from P2...")

message = {
    "type": "ELECTION",
    "sender": 2
}

response = send_message(
    "127.0.0.1",
    5002,
    message
)

print("\nElection response:")
print(response)

print("\nWaiting for election to complete...")

time.sleep(4)

print("\n===== FINAL LEADER STATUS =====")

for node_id in range(1, 7):

    response = send_message(
        "127.0.0.1",
        5000 + node_id,
        {
            "type": "STATUS",
            "sender": 0
        }
    )

    print(
        f"P{node_id} | "
        f"Leader: P{response.get('leader')}"
    )
