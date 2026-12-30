
from communication import send_message

print("\n===== TCP COMMUNICATION TEST =====")

message = {
    "type": "TEST",
    "sender": "P1",
    "receiver": "P2",
    "content": "Hello from Process P1"
}

response = send_message(
    "127.0.0.1",
    5002,
    message
)

print("\nMessage sent from P1 to P2")

print("Response received:")
print(response)
