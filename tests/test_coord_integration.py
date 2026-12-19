"""Real HTTP and process crashes, isolated from the demo databases."""
from concurrent.futures import ThreadPoolExecutor
import os
import threading
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import requests


def eventually(predicate):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise AssertionError("Services did not converge")


def test_three_processes(tmp_path):
    with ExitStack() as sockets:
        ports = []
        for _ in range(3):
            sock = sockets.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports.append(str(sock.getsockname()[1]))
    coord, airline, hotel = [f"http://127.0.0.1:{p}" for p in ports]
    env = dict(os.environ, BIND_HOST="127.0.0.1", STORAGE_DIR=str(tmp_path),
               COORD_PORT=ports[0], COORD_URL=coord, AIRLINE_URL=airline,
               HOTEL_URL=hotel, RECOVERY_POLL_INTERVAL="0.1", DECISION_RETRY_INTERVAL="0.1",
               COORDINATOR_TIMEOUT="2", NO_PROXY="127.0.0.1")
    processes = []

    def launch(url, *args):
        process = subprocess.Popen([sys.executable, "-m", *args], env=env,
                                   cwd=Path(__file__).resolve().parents[1])
        processes.append(process)
        def ready():
            assert process.poll() is None, f"{url} exited with {process.returncode}"
            return requests.get(url + "/health", timeout=1).json()["status"] == "READY"

        try:
            eventually(ready)
        except AssertionError as exc:
            raise AssertionError(f"Startup failed for {url}, pid={process.pid}: {exc}") from exc
        return process

    def post(path, data):
        response = requests.post(coord + path, json=data, timeout=30)
        response.raise_for_status()
        return response.json()

    def state(url):
        return requests.get(url + "/state", timeout=2).json()

    def consistent(count):
        a, h = state(airline), state(hotel)
        return (not a["locks"] and not h["locks"] and
                a["resources"]["VN123"]["available"] == 10 - count and
                h["resources"]["REX_101"]["available"] == 5 - count)

    try:
        launch(airline, "resource_managers.rm_server", "--name", "AIRLINE", "--port", ports[1])
        launch(hotel, "resource_managers.rm_server", "--name", "HOTEL", "--port", ports[2])
        server = launch(coord, "coordinator.tp_monitor")
        booking = dict(flight_id="VN123", hotel_id="REX_101", flight_qty=1, hotel_qty=1,
                       idempotency_token="normal")
        started = post("/begin_transaction", dict(booking, idempotency_token="cancel"))
        key = {"tx_id": started["tx_id"]}
        assert started["status"] == "IN_PROGRESS"
        status_url = coord + "/transaction_status/" + key["tx_id"]
        assert requests.get(status_url, timeout=2).json()["decision"] == "WAITING"
        assert post("/abort_transaction", key)["status"] == "ABORTED"
        assert post("/end_transaction", key)["status"] == "ABORTED"
        assert requests.get(status_url, timeout=2).json()["decision"] == "GLOBAL_ABORT"
        assert consistent(0)
        started = post("/begin_transaction", booking)
        committed = post("/end_transaction", {"tx_id": started["tx_id"]})
        assert committed["status"] == "COMMITTED"
        assert post("/book", booking) == committed
        assert post("/book", dict(booking, hotel_id="SOLD_OUT_999",
                                  idempotency_token="full"))["status"] == "ABORTED"
        assert consistent(1)
        for flag, outcome, count in [("crash_after_votes_collected", "ABORTED", 1),
                                     ("crash_after_decision_log", "COMMITTED", 2)]:
            post("/chaos/config", {flag: True})
            booking["idempotency_token"] = flag
            try:
                post("/book", booking)
            except requests.ConnectionError:
                pass
            assert server.wait(timeout=5) == 1
            assert state(airline)["locks"] and state(hotel)["locks"]
            server = launch(coord, "coordinator.tp_monitor")
            assert post("/book", booking)["status"] == outcome
            eventually(lambda: consistent(count))
            eventually(lambda: requests.get(coord + "/wal", timeout=1).json()[
                "lines"][-1]["type"] == "TX_COMPLETE")

        unknown = {"tx_id": "absent"}
        assert requests.get(coord + "/transactions/absent", timeout=2).status_code == 404
        assert requests.get(coord + "/transaction_status/absent", timeout=2).json()["decision"] == "GLOBAL_ABORT"
        assert requests.post(coord + "/end_transaction", json=unknown, timeout=2).status_code == 404

        # Two trips have committed. Exactly three rooms remain for the burst.
        gate = threading.Barrier(30, timeout=10)

        def reserve(index):
            gate.wait()
            return post("/book", dict(booking, idempotency_token=f"burst-{index}"))["status"]

        with ThreadPoolExecutor(30) as pool:
            outcomes = list(pool.map(reserve, range(30)))
        assert outcomes.count("COMMITTED") == 3
        assert outcomes.count("ABORTED") == 27
        eventually(lambda: consistent(5))

        # A second URL for Airline must never supply the Hotel vote or ACK.
        server.kill()
        server.wait(timeout=5)
        env["HOTEL_URL"] = airline.replace("127.0.0.1", "localhost")
        server = launch(coord, "coordinator.tp_monitor")
        bad = post("/book", dict(booking, idempotency_token="alias", hotel_id="VN123"))
        assert bad["status"] == "ABORTED"
        assert consistent(5)
        assert requests.get(coord + "/wal", timeout=2).json()["lines"][-1]["type"] == "GLOBAL_ABORT"
        server.kill()
        server.wait(timeout=5)
        env["HOTEL_URL"] = hotel
        launch(coord, "coordinator.tp_monitor")
        eventually(lambda: requests.get(coord + "/wal", timeout=2).json()["lines"][-1]["type"] == "TX_COMPLETE")
        assert consistent(5)
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)
