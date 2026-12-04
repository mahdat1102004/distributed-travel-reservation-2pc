import argparse
import atexit
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional
import webbrowser

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
import requests
import uvicorn


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORAGE = ROOT / "storage"
DASHBOARD_PATH = ROOT / "client_chaos" / "dashboard" / "index.html"
SERVICES = ("MOCK", "AIRLINE", "HOTEL")
PORTS = {"MOCK": 8000, "AIRLINE": 8001, "HOTEL": 8002}
URLS = {name: "http://127.0.0.1:{}".format(port) for name, port in PORTS.items()}


def _read_disk_wal(wal_path: Path, limit: int = 50) -> Dict[str, Any]:
    if not wal_path.exists():
        return {"exists": False, "lines": [], "torn_tail": False}
    raw = wal_path.read_bytes()
    rows: List[Dict[str, Any]] = []
    torn_tail = False
    split_lines = raw.splitlines(keepends=True)
    for idx, raw_line in enumerate(split_lines):
        complete = raw_line.endswith((b"\n", b"\r"))
        try:
            entry = json.loads(raw_line.decode("utf-8").strip())
            if not isinstance(entry, dict):
                raise ValueError("WAL record must be a JSON object")
            if not complete and idx == len(split_lines) - 1:
                raise ValueError("Incomplete final WAL line")
            rows.append(entry)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            if idx == len(split_lines) - 1:
                torn_tail = True
            break
    return {"exists": True, "lines": rows[-limit:], "torn_tail": torn_tail}


class WorkbenchManager:
    def __init__(
        self,
        storage_dir: Optional[Path] = None,
        mock_url: str = URLS["MOCK"],
        airline_url: str = URLS["AIRLINE"],
        hotel_url: str = URLS["HOTEL"],
    ):
        self.storage_dir = Path(storage_dir or DEFAULT_STORAGE)
        self.urls = {
            "MOCK": mock_url.rstrip("/"),
            "AIRLINE": airline_url.rstrip("/"),
            "HOTEL": hotel_url.rstrip("/"),
        }
        self.processes: Dict[str, subprocess.Popen] = {}
        self.lock = threading.RLock()

    def _is_alive(self, name: str) -> bool:
        proc = self.processes.get(name)
        return proc is not None and proc.poll() is None

    def _build_command(self, name: str) -> tuple[list[str], dict[str, str]]:
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        env["BIND_HOST"] = "127.0.0.1"
        if name == "MOCK":
            cmd = [
                sys.executable,
                "-m",
                "rm_tools.mock_coord",
                "--host",
                "127.0.0.1",
                "--port",
                str(PORTS["MOCK"]),
                "--default-decision",
                "WAITING",
            ]
        else:
            env["STORAGE_DIR"] = str(self.storage_dir)
            env["COORD_URL"] = self.urls["MOCK"]
            cmd = [
                sys.executable,
                "-m",
                "resource_managers.rm_server",
                "--name",
                name,
                "--port",
                str(PORTS[name]),
            ]
        return cmd, env

    def start(self, name: str, wait: bool = True) -> Dict[str, Any]:
        name = name.upper()
        if name not in SERVICES:
            raise ValueError("Unknown service: {}".format(name))
        with self.lock:
            if not self._is_alive(name):
                cmd, env = self._build_command(name)
                self.processes[name] = subprocess.Popen(cmd, cwd=str(ROOT), env=env)
        if wait:
            self.wait_ready(name)
        return self.process_info(name)

    def kill(self, name: str) -> Dict[str, Any]:
        name = name.upper()
        if name not in SERVICES:
            raise ValueError("Unknown service: {}".format(name))
        with self.lock:
            proc = self.processes.get(name)
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
            return self.process_info(name)

    def restart(self, name: str, wait: bool = True) -> Dict[str, Any]:
        self.kill(name)
        time.sleep(0.15)
        return self.start(name, wait=wait)

    def wait_ready(self, name: str, timeout: float = 15.0) -> None:
        url = self.urls[name]
        deadline = time.monotonic() + timeout
        last_error = "not responding"
        while time.monotonic() < deadline:
            with self.lock:
                proc = self.processes.get(name)
                if proc is not None and proc.poll() is not None:
                    raise RuntimeError(
                        "{} exited early with code {} (check if port {} is already in use)".format(
                            name, proc.returncode, PORTS[name]
                        )
                    )
            try:
                if name == "MOCK":
                    resp = requests.get(url + "/mock/queries", timeout=0.4)
                    resp.raise_for_status()
                    return
                resp = requests.get(url + "/health", timeout=0.4)
                if resp.ok and resp.json().get("status") == "READY":
                    return
                last_error = resp.text
            except requests.RequestException as exc:
                last_error = str(exc)
            time.sleep(0.15)
        raise RuntimeError("{} did not become ready: {}".format(name, last_error))

    def _clear_storage(self) -> None:
        if not self.storage_dir.exists():
            return
        last_exc: Optional[Exception] = None
        for _ in range(10):
            try:
                shutil.rmtree(self.storage_dir)
                return
            except OSError as exc:
                last_exc = exc
                time.sleep(0.1)
        if last_exc is not None:
            raise last_exc

    def start_all(self, reset_storage: bool = False) -> Dict[str, Any]:
        with self.lock:
            if reset_storage:
                self.close()
                self._clear_storage()
            for name in SERVICES:
                self.start(name, wait=False)
        for name in SERVICES:
            self.wait_ready(name)
        return self.status()

    def close(self) -> None:
        with self.lock:
            for name in ("AIRLINE", "HOTEL", "MOCK"):
                self.kill(name)

    def process_info(self, name: str) -> Dict[str, Any]:
        with self.lock:
            proc = self.processes.get(name)
            running = proc is not None and proc.poll() is None
            return {
                "running": running,
                "pid": proc.pid if proc is not None else None,
                "exit_code": None if proc is None else proc.poll(),
                "url": self.urls[name],
            }

    def status(self) -> Dict[str, Any]:
        processes = {name: self.process_info(name) for name in SERVICES}
        mock_state: Dict[str, Any] = {
            "reachable": False,
            "default_decision": None,
            "decisions": {},
            "queries": [],
        }
        try:
            resp = requests.get(self.urls["MOCK"] + "/mock/state", timeout=0.4)
            if resp.ok:
                payload = resp.json()
                mock_state = {
                    "reachable": True,
                    "default_decision": payload.get("default_decision"),
                    "decisions": payload.get("decisions") or {},
                    "queries": payload.get("queries") or [],
                }
        except requests.RequestException:
            pass
        return {
            "ok": True,
            "storage_dir": str(self.storage_dir),
            "processes": processes,
            "mock": mock_state,
        }

    def read_disk_snapshot(self, name: str, limit: int = 40) -> Dict[str, Any]:
        name = name.upper()
        if name not in ("AIRLINE", "HOTEL"):
            raise ValueError("Disk snapshot is only available for AIRLINE or HOTEL")
        rm_dir = self.storage_dir / name
        db_path = rm_dir / "{}_db.json".format(name)
        wal_path = rm_dir / "{}_wal.log".format(name)
        db_payload: Optional[Dict[str, Any]] = None
        db_error: Optional[str] = None
        if db_path.exists():
            try:
                db_payload = json.loads(db_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                db_error = str(exc)
        wal_info = _read_disk_wal(wal_path, limit=limit)
        return {
            "server": name,
            "db_exists": db_path.exists(),
            "db_path": str(db_path),
            "db": db_payload,
            "db_error": db_error,
            "wal_exists": wal_info["exists"],
            "wal_path": str(wal_path),
            "wal_lines": wal_info["lines"],
            "torn_tail": wal_info["torn_tail"],
        }


def create_app(
    manager: Optional[WorkbenchManager] = None,
    autostart: bool = False,
    reset_storage: bool = False,
    open_url: Optional[str] = None,
) -> FastAPI:
    wb = manager or WorkbenchManager()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if autostart:
            wb.start_all(reset_storage=reset_storage)
        if open_url:
            threading.Timer(0.4, lambda: webbrowser.open(open_url)).start()
        try:
            yield
        finally:
            wb.close()

    app = FastAPI(title="Student 2 Standalone Demo Workbench", lifespan=lifespan)
    app.state.manager = wb
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )

    @app.get("/")
    def serve_dashboard():
        if not DASHBOARD_PATH.exists():
            raise HTTPException(status_code=404, detail="Dashboard file not found")
        return FileResponse(
            str(DASHBOARD_PATH),
            media_type="text/html",
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/workbench/status")
    def workbench_status():
        return wb.status()

    @app.post("/workbench/reset")
    def workbench_reset():
        try:
            return wb.start_all(reset_storage=True)
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.post("/workbench/process/{name}/{action}")
    def workbench_process(name: str, action: str):
        target = name.upper()
        op = action.lower()
        if target not in SERVICES:
            raise HTTPException(status_code=400, detail="Unknown service: {}".format(name))
        if op not in ("start", "kill", "restart"):
            raise HTTPException(status_code=400, detail="Unsupported action: {}".format(action))
        try:
            if op == "start":
                result = wb.start(target, wait=True)
            elif op == "kill":
                result = wb.kill(target)
            else:
                result = wb.restart(target, wait=True)
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        return {"service": target, "action": op, "process": result, "status": wb.status()}

    @app.get("/workbench/disk/{name}")
    def workbench_disk(name: str, limit: int = 40):
        try:
            return wb.read_disk_snapshot(name, limit=max(1, min(limit, 200)))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/workbench/torn-wal/{name}")
    def workbench_torn_wal(name: str):
        target = name.upper()
        if target not in ("AIRLINE", "HOTEL"):
            raise HTTPException(status_code=400, detail="Only AIRLINE or HOTEL WAL can be modified")
        wal_path = wb.storage_dir / target / "{}_wal.log".format(target)
        wal_path.parent.mkdir(parents=True, exist_ok=True)
        with wal_path.open("ab") as stream:
            stream.write(b'{"lsn":999,"type":"GLOBAL_COMMIT"')
            stream.flush()
        return {"status": "TORN_TAIL_APPENDED", "server": target, "wal_path": str(wal_path)}

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Student 2 100%-dashboard demo launcher")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8005)
    parser.add_argument("--no-open", action="store_true", help="Do not open the browser automatically")
    parser.add_argument("--no-autostart", action="store_true", help="Start workbench without launching MOCK/RMs")
    parser.add_argument("--keep-storage", action="store_true", help="Keep existing ./storage on startup")
    args = parser.parse_args()

    manager = WorkbenchManager()
    atexit.register(manager.close)
    dashboard_url = "http://{}:{}/".format(args.host, args.port)
    app = create_app(
        manager=manager,
        autostart=not args.no_autostart,
        reset_storage=not args.keep_storage,
        open_url=None if args.no_open else dashboard_url,
    )
    print("[WORKBENCH] Student 2 Dashboard ready at {}".format(dashboard_url), flush=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
