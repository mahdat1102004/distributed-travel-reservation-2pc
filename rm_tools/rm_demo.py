import argparse
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Dict, Iterable, Optional

import requests


ROOT = Path(__file__).resolve().parents[1]
STORAGE = ROOT / "storage"
PORTS = {"AIRLINE": 8001, "HOTEL": 8002}
URLS = {name: "http://127.0.0.1:{}".format(port) for name, port in PORTS.items()}
MOCK_URL = "http://127.0.0.1:8000"


class DemoSupervisor:
    def __init__(self, docker: bool = False):
        self.docker = docker
        self.processes: Dict[str, subprocess.Popen] = {}

    def _docker(self, *args: str) -> None:
        subprocess.run(["docker", "compose", *args], cwd=str(ROOT), check=True)

    def _start_process(self, name: str) -> None:
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        env["BIND_HOST"] = "127.0.0.1"
        if name == "MOCK":
            command = [
                sys.executable,
                "-m",
                "rm_tools.mock_coord",
                "--host",
                "127.0.0.1",
                "--port",
                "8000",
                "--default-decision",
                "WAITING",
            ]
        else:
            env["STORAGE_DIR"] = str(STORAGE)
            env["COORD_URL"] = MOCK_URL
            command = [
                sys.executable,
                "-m",
                "resource_managers.rm_server",
                "--name",
                name,
                "--port",
                str(PORTS[name]),
            ]
        self.processes[name] = subprocess.Popen(command, cwd=str(ROOT), env=env)

    def start(self, name: str) -> None:
        if name == "MOCK":
            self._start_process(name)
        elif self.docker:
            self._docker("start", name.lower())
        else:
            existing = self.processes.get(name)
            if existing is None or existing.poll() is not None:
                self._start_process(name)

    def kill(self, name: str) -> None:
        if name == "MOCK":
            process = self.processes.get(name)
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
        elif self.docker:
            self._docker("kill", name.lower())
        else:
            process = self.processes.get(name)
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)

    def restart(self, name: str) -> None:
        self.kill(name)
        time.sleep(0.15)
        self.start(name)

    def wait_crashed(self, name: str, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.docker:
                result = subprocess.run(
                    ["docker", "compose", "ps", "--status", "running", "-q", name.lower()],
                    cwd=str(ROOT),
                    check=False,
                    capture_output=True,
                    text=True,
                )
                if not result.stdout.strip():
                    return
            else:
                process = self.processes.get(name)
                if process is not None and process.poll() is not None:
                    return
            time.sleep(0.05)
        raise AssertionError("{} did not crash at the armed chaos point".format(name))

    def wait_ready(self, name: str, timeout: float = 15.0) -> None:
        url = MOCK_URL if name == "MOCK" else URLS[name]
        deadline = time.monotonic() + timeout
        last_error = "not responding"
        while time.monotonic() < deadline:
            try:
                response = requests.get(url + "/health", timeout=0.4) if name != "MOCK" else None
                if name == "MOCK":
                    requests.get(url + "/mock/queries", timeout=0.4).raise_for_status()
                    return
                if response is not None and response.ok and response.json().get("status") == "READY":
                    return
                last_error = response.text if response is not None else last_error
            except requests.RequestException as exc:
                last_error = str(exc)
            time.sleep(0.15)
        raise RuntimeError("{} did not become ready: {}".format(name, last_error))

    def close(self) -> None:
        if self.docker:
            subprocess.run(
                ["docker", "compose", "down"],
                cwd=str(ROOT),
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        for name in ("AIRLINE", "HOTEL", "MOCK"):
            self.kill(name)


class Demo:
    def __init__(self, docker: bool, pause: bool):
        self.supervisor = DemoSupervisor(docker)
        self.docker = docker
        self.pause = pause

    def reset_cluster(self) -> None:
        self.supervisor.close()
        if self.docker:
            subprocess.run(
                ["docker", "compose", "down", "-v"],
                cwd=str(ROOT),
                check=True,
                stdout=subprocess.DEVNULL,
            )
            self.supervisor.start("MOCK")
            self.supervisor._docker("up", "-d", "airline", "hotel")
        else:
            if STORAGE.exists():
                shutil.rmtree(STORAGE)
            self.supervisor.start("MOCK")
            for name in ("AIRLINE", "HOTEL"):
                self.supervisor.start(name)
        self.supervisor.wait_ready("MOCK")
        for name in ("AIRLINE", "HOTEL"):
            self.supervisor.wait_ready(name)

    def _request(
        self,
        manager: str,
        method: str,
        path: str,
        payload: Optional[dict] = None,
        expected: Iterable[int] = (200,),
        timeout: float = 3.0,
    ) -> requests.Response:
        url = URLS[manager] + path
        response = requests.request(method, url, json=payload, timeout=timeout)
        if response.status_code not in expected:
            raise AssertionError(
                "{} {} returned {} (expected {}): {}".format(
                    method, url, response.status_code, tuple(expected), response.text
                )
            )
        return response

    def prepare(self, manager: str, tx_id: str, rid: str, quantity: int = 1) -> dict:
        return self._request(
            manager,
            "POST",
            "/prepare",
            {"tx_id": tx_id, "resource_id": rid, "quantity": quantity},
        ).json()

    def decide(self, manager: str, tx_id: str, decision: str) -> None:
        print("[COORD] (simulated) Tx {} -> {}".format(tx_id, decision), flush=True)
        requests.post(
            MOCK_URL + "/mock/decision",
            json={"tx_id": tx_id, "decision": decision},
            timeout=2,
        ).raise_for_status()
        endpoint = "/commit" if decision == "GLOBAL_COMMIT" else "/abort"
        self._request(manager, "POST", endpoint, {"tx_id": tx_id})

    def state(self, manager: str) -> dict:
        return self._request(manager, "GET", "/state").json()

    def configure(self, manager: str, **values: object) -> dict:
        return self._request(manager, "POST", "/chaos/config", values).json()["config"]

    def assert_clean(self, manager: str) -> None:
        state = self.state(manager)
        assert state["locks"] == {}, "{} leaked locks: {}".format(manager, state["locks"])
        assert state["tentative"] == {}, "{} leaked tentative writes".format(manager)

    def _scenario(self, number: int, title: str, run) -> None:
        print("\n=== Scenario {}: {} ===".format(number, title), flush=True)
        try:
            run()
            print("[SYSTEM] Scenario {} PASS".format(number), flush=True)
        except Exception as exc:
            print("[SYSTEM] Scenario {} FAIL: {}".format(number, exc), flush=True)
            raise
        if self.pause:
            input("Press Enter to continue...")

    def scenario_1(self) -> None:
        self.reset_cluster()
        print("[COORD] (simulated) Multicast VOTE_REQUEST", flush=True)
        assert self.prepare("AIRLINE", "Tx_101", "VN123")["vote"] == "VOTE_COMMIT"
        assert self.prepare("HOTEL", "Tx_101", "REX_101")["vote"] == "VOTE_COMMIT"
        self.decide("AIRLINE", "Tx_101", "GLOBAL_COMMIT")
        self.decide("HOTEL", "Tx_101", "GLOBAL_COMMIT")
        assert self.state("AIRLINE")["resources"]["VN123"]["available"] == 9
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 4
        self.assert_clean("AIRLINE")
        self.assert_clean("HOTEL")
        assert len([r for r in self._wal("HOTEL") if r["type"] == "GLOBAL_COMMIT"]) == 1

    def scenario_2(self) -> None:
        self.reset_cluster()
        assert self.prepare("AIRLINE", "Tx_201", "VN123")["vote"] == "VOTE_COMMIT"
        assert self.prepare("HOTEL", "Tx_201", "SOLD_OUT_999")["vote"] == "VOTE_ABORT"
        self.decide("AIRLINE", "Tx_201", "GLOBAL_ABORT")
        self.decide("HOTEL", "Tx_201", "GLOBAL_ABORT")
        assert self.state("AIRLINE")["resources"]["VN123"]["available"] == 10
        assert self.state("HOTEL")["resources"]["SOLD_OUT_999"]["available"] == 0
        self.assert_clean("AIRLINE")
        self.assert_clean("HOTEL")
        assert any(row["type"] == "VOTE_ABORT" and row["resource_id"] == "SOLD_OUT_999" for row in self._wal("HOTEL"))

    def scenario_3(self) -> None:
        self.reset_cluster()
        assert self.prepare("AIRLINE", "Tx_301", "VJ456")["vote"] == "VOTE_COMMIT"
        conflict = self.prepare("AIRLINE", "Tx_302", "VJ456")
        assert conflict["vote"] == "VOTE_ABORT" and conflict["reason"] == "Lock Conflict"
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "Tx_302"})
        assert self.state("AIRLINE")["locks"] == {"VJ456": "Tx_301"}
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "Tx_301"})
        self.assert_clean("AIRLINE")
        assert self.state("AIRLINE")["resources"]["VJ456"]["available"] == 1

    def scenario_4(self) -> None:
        # A returned vote is durable before the process exits; the recovered participant blocks on WAITING.
        self.reset_cluster()
        self.configure("HOTEL", crash_after_vote_reply=True)
        response = self.prepare("HOTEL", "Tx_401", "REX_101")
        assert response["vote"] == "VOTE_COMMIT"
        self.supervisor.wait_crashed("HOTEL")
        self.supervisor.start("HOTEL")
        self.supervisor.wait_ready("HOTEL")
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and self.state("HOTEL")["locks"].get("REX_101") != "Tx_401":
            time.sleep(0.05)
        assert self.state("HOTEL")["locks"].get("REX_101") == "Tx_401"
        self.supervisor.kill("MOCK")
        time.sleep(0.65)
        assert self.state("HOTEL")["locks"].get("REX_101") == "Tx_401"
        self.supervisor.start("MOCK")
        self.supervisor.wait_ready("MOCK")
        requests.post(MOCK_URL + "/mock/decision", json={"tx_id": "Tx_401", "decision": "GLOBAL_COMMIT"}, timeout=2).raise_for_status()
        self._wait_state("HOTEL", "Tx_401", "COMMITTED")
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 4
        self.assert_clean("HOTEL")

        # The pre-reply crash path recovers the READY vote and honors GLOBAL_ABORT.
        self.reset_cluster()
        self.configure("HOTEL", crash_after_vote_log=True)
        try:
            self._request("HOTEL", "POST", "/prepare", {"tx_id": "Tx_402", "resource_id": "REX_101", "quantity": 1})
        except requests.RequestException:
            pass
        self.supervisor.wait_crashed("HOTEL")
        self.supervisor.start("HOTEL")
        self.supervisor.wait_ready("HOTEL")
        requests.post(MOCK_URL + "/mock/decision", json={"tx_id": "Tx_402", "decision": "GLOBAL_ABORT"}, timeout=2).raise_for_status()
        self._wait_state("HOTEL", "Tx_402", "ABORTED")
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 5
        self.assert_clean("HOTEL")

    def scenario_5(self) -> None:
        self.reset_cluster()
        self.prepare("HOTEL", "Tx_501", "REX_101")
        self.configure("HOTEL", crash_after_commit_log=True)
        try:
            self._request("HOTEL", "POST", "/commit", {"tx_id": "Tx_501"})
        except requests.RequestException:
            pass
        self.supervisor.wait_crashed("HOTEL")
        self.supervisor.start("HOTEL")
        self.supervisor.wait_ready("HOTEL")
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 4
        self._request("HOTEL", "POST", "/commit", {"tx_id": "Tx_501"})
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 4
        commits = [row for row in self._wal("HOTEL") if row["type"] == "GLOBAL_COMMIT" and row["tx_id"] == "Tx_501"]
        assert len(commits) == 1
        assert self.state("HOTEL")["applied_lsn"] == commits[0]["lsn"]
        self.assert_clean("HOTEL")

    def scenario_6(self) -> None:
        self.reset_cluster()
        assert self.prepare("AIRLINE", "Tx_601", "VN123")["vote"] == "VOTE_COMMIT"
        assert self.prepare("HOTEL", "Tx_601", "REX_101")["vote"] == "VOTE_COMMIT"
        self.configure("HOTEL", drop_response=True)
        self._request("HOTEL", "POST", "/commit", {"tx_id": "Tx_601"}, expected=(504,))
        self._request("HOTEL", "POST", "/commit", {"tx_id": "Tx_601"})
        self._request("AIRLINE", "POST", "/commit", {"tx_id": "Tx_601"})
        self._request("AIRLINE", "POST", "/commit", {"tx_id": "Tx_601"})
        self._request("HOTEL", "POST", "/prepare", {"tx_id": "Tx_601", "resource_id": "VN123", "quantity": 1}, expected=(409,))
        self._request("AIRLINE", "POST", "/prepare", {"tx_id": "Tx_601", "resource_id": "VN123", "quantity": 2}, expected=(409,))
        assert self.state("HOTEL")["resources"]["REX_101"]["available"] == 4
        self.assert_clean("AIRLINE")
        self.assert_clean("HOTEL")

        self.prepare("AIRLINE", "Tx_602", "VN123")
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "Tx_602"})
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "Tx_602"})
        self._request("AIRLINE", "POST", "/prepare", {"tx_id": "Tx_602", "resource_id": "VN123", "quantity": 2}, expected=(409,))
        self._request("AIRLINE", "POST", "/commit", {"tx_id": "missing"}, expected=(409,))
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "missing"})
        self._request("AIRLINE", "POST", "/abort", {"tx_id": "Tx_601"}, expected=(409,))
        self._request("AIRLINE", "POST", "/prepare", {"tx_id": "invalid", "resource_id": "VN123", "quantity": 0}, expected=(422,))

    def scenario_7(self) -> None:
        self.reset_cluster()
        self.prepare("AIRLINE", "Tx_701", "VN123")
        self.decide("AIRLINE", "Tx_701", "GLOBAL_COMMIT")
        if self.docker:
            subprocess.run(
                [
                    "docker",
                    "compose",
                    "exec",
                    "-T",
                    "airline",
                    "python",
                    "-c",
                    "open('/data/AIRLINE/AIRLINE_wal.log','ab').write(b'{\"lsn\":999,\"type\":\"GLOBAL_COMMIT\"')",
                ],
                cwd=str(ROOT),
                check=True,
            )
        else:
            wal_path = STORAGE / "AIRLINE" / "AIRLINE_wal.log"
            with wal_path.open("ab") as stream:
                stream.write(b'{"lsn":999,"type":"GLOBAL_COMMIT"')
                stream.flush()
        self.supervisor.restart("AIRLINE")
        self.supervisor.wait_ready("AIRLINE")
        assert self.state("AIRLINE")["resources"]["VN123"]["available"] == 9
        assert all(row["lsn"] < 999 for row in self._wal("AIRLINE"))
        self.assert_clean("AIRLINE")

    def scenario_8(self) -> None:
        self.reset_cluster()
        self.configure("AIRLINE", delay_ms=150)
        count = 8
        barrier = threading.Barrier(count)
        results = []
        errors = []

        def reserve(index: int) -> None:
            tx_id = "Tx_80{}".format(index)
            try:
                barrier.wait(timeout=3)
                results.append(self.prepare("AIRLINE", tx_id, "VJ456"))
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=reserve, args=(i,)) for i in range(count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        if errors:
            raise errors[0]
        winners = [row for row in results if row["vote"] == "VOTE_COMMIT"]
        conflicts = [row for row in results if row["reason"] == "Lock Conflict"]
        assert len(winners) == 1
        assert len(conflicts) == count - 1
        winner_id = winners[0]["tx_id"]
        self._request("AIRLINE", "POST", "/abort", {"tx_id": winner_id})
        self.assert_clean("AIRLINE")
        assert self.state("AIRLINE")["resources"]["VJ456"]["available"] == 1

    def _wait_state(self, manager: str, tx_id: str, expected: str) -> None:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if self.state(manager).get("tx_history", {}).get(tx_id, {}).get("state") == expected:
                return
            time.sleep(0.05)
        raise AssertionError("{} did not reach {}".format(tx_id, expected))

    def _wal(self, manager: str) -> list:
        return self._request(manager, "GET", "/wal?limit=500").json()["lines"]

    def run(self, only: Optional[int] = None) -> None:
        scenarios = {
            1: ("Happy path: both resource managers commit", self.scenario_1),
            2: ("Business rollback for a sold-out room", self.scenario_2),
            3: ("No-wait lock conflict and lock ownership", self.scenario_3),
            4: ("READY crash recovery and blocking decisions", self.scenario_4),
            5: ("Redo after GLOBAL_COMMIT WAL crash point", self.scenario_5),
            6: ("Idempotency, lost response, and API errors", self.scenario_6),
            7: ("Torn WAL tail repair", self.scenario_7),
            8: ("Concurrent prepare stress", self.scenario_8),
        }
        selected = [(only, scenarios[only])] if only else list(scenarios.items())
        try:
            for number, (title, function) in selected:
                self._scenario(number, title, function)
        finally:
            self.supervisor.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Standalone Resource Manager demo")
    parser.add_argument("--docker", action="store_true", help="Run the RMs with Docker Compose")
    parser.add_argument("--only", type=int, choices=range(1, 9), help="Run just one scenario")
    parser.add_argument("--pause", action="store_true", help="Wait for Enter between scenarios")
    args = parser.parse_args()
    Demo(args.docker, args.pause).run(args.only)


if __name__ == "__main__":
    main()
