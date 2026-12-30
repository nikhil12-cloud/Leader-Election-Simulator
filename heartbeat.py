
import threading
import time

from communication import send_message

HOST = "127.0.0.1"

HEARTBEAT_INTERVAL = 2
FAILURE_TIMEOUT = 5


class HeartbeatMonitor:

    def __init__(self, process_id, get_leader, on_failure):

        self.process_id = process_id
        self.get_leader = get_leader
        self.on_failure = on_failure

        self.running = False
        self.last_success = None

        self._stop_event = threading.Event()
        self._thread = None

        self._observed_leader = None
        self._failure_started = None
        self._failure_reported = False

    def monitor(self):

        self.running = True

        print(
            f"[P{self.process_id}] Heartbeat monitor started.",
            flush=True
        )

        while not self._stop_event.is_set():

            leader = self.get_leader()

            # No coordinator or this process is coordinator.
            if leader is None or leader == self.process_id:

                self._observed_leader = leader
                self._failure_started = None
                self._failure_reported = False
                self.last_success = None

                self._stop_event.wait(HEARTBEAT_INTERVAL)
                continue

            # Reset monitoring when coordinator changes.
            if leader != self._observed_leader:

                self._observed_leader = leader
                self._failure_started = None
                self._failure_reported = False

                print(
                    f"[P{self.process_id}] "
                    f"Monitoring coordinator P{leader}.",
                    flush=True
                )

            response = send_message(
                HOST,
                5000 + leader,
                {
                    "type": "HEARTBEAT",
                    "sender": self.process_id
                }
            )

            current_time = time.monotonic()

            if response.get("status") == "SUCCESS":

                self.last_success = current_time
                self._failure_started = None
                self._failure_reported = False

                print(
                    f"[P{self.process_id}] "
                    f"Heartbeat received from P{leader}.",
                    flush=True
                )

            else:

                if self._failure_started is None:

                    self._failure_started = current_time

                    print(
                        f"[P{self.process_id}] "
                        f"Heartbeat lost from P{leader}.",
                        flush=True
                    )

                elapsed = current_time - self._failure_started

                print(
                    f"[P{self.process_id}] "
                    f"Heartbeat timeout: {elapsed:.1f}s",
                    flush=True
                )

                if (
                    elapsed >= FAILURE_TIMEOUT
                    and not self._failure_reported
                ):

                    self._failure_reported = True

                    print(
                        f"\n[P{self.process_id}] "
                        f"COORDINATOR P{leader} DECLARED FAILED!",
                        flush=True
                    )

                    self.on_failure(leader)

            self._stop_event.wait(HEARTBEAT_INTERVAL)

        self.running = False

        print(
            f"[P{self.process_id}] Heartbeat monitor stopped.",
            flush=True
        )

    def start(self):

        if self._thread and self._thread.is_alive():
            return

        self._stop_event.clear()

        self._thread = threading.Thread(
            target=self.monitor,
            daemon=True
        )

        self._thread.start()

    def stop(self):

        self._stop_event.set()

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)

        self.running = False
