
import socket
import json


def receive_exact(connection, size):

    data = b""

    while len(data) < size:

        chunk = connection.recv(size - len(data))

        if not chunk:
            raise ConnectionError("Connection closed unexpectedly")

        data += chunk

    return data


def send_message(host, port, message):

    try:

        with socket.create_connection(
            (host, port),
            timeout=3
        ) as client:

            client.settimeout(3)

            data = json.dumps(message).encode("utf-8")

            # Send message length
            client.sendall(len(data).to_bytes(4, "big"))

            # Send actual message
            client.sendall(data)

            # Receive response length
            length_data = receive_exact(client, 4)

            response_length = int.from_bytes(
                length_data,
                "big"
            )

            # Receive complete response
            response_data = receive_exact(
                client,
                response_length
            )

            return json.loads(
                response_data.decode("utf-8")
            )

    except Exception as error:

        return {
            "status": "ERROR",
            "message": str(error)
        }


def receive_message(connection):

    length_data = receive_exact(connection, 4)

    message_length = int.from_bytes(
        length_data,
        "big"
    )

    message_data = receive_exact(
        connection,
        message_length
    )

    return json.loads(
        message_data.decode("utf-8")
    )


def send_response(connection, response):

    response_data = json.dumps(response).encode("utf-8")

    connection.sendall(
        len(response_data).to_bytes(4, "big")
    )

    connection.sendall(response_data)

