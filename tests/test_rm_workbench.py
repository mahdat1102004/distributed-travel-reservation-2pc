import json
from pathlib import Path

from fastapi.testclient import TestClient

from rm_tools.mock_coord import create_app as create_mock_app
from rm_tools.rm_workbench import WorkbenchManager, create_app


def test_mock_coord_state_and_reset():
    with TestClient(create_mock_app(default_decision="WAITING")) as client:
        assert client.post("/mock/decision", json={"tx_id": "tx-9", "decision": "GLOBAL_COMMIT"}).status_code == 200
        assert client.get("/transaction_status/tx-9").json()["decision"] == "GLOBAL_COMMIT"
        state = client.get("/mock/state").json()
        assert state["default_decision"] == "WAITING"
        assert state["decisions"] == {"tx-9": "GLOBAL_COMMIT"}
        assert len(state["queries"]) == 1

        assert client.post("/mock/reset").json()["status"] == "RESET"
        reset_state = client.get("/mock/state").json()
        assert reset_state["decisions"] == {}
        assert reset_state["queries"] == []


def test_workbench_serves_dashboard_and_disk_inspector(tmp_path: Path):
    manager = WorkbenchManager(storage_dir=tmp_path)
    hotel_dir = tmp_path / "HOTEL"
    hotel_dir.mkdir(parents=True)
    (hotel_dir / "HOTEL_db.json").write_text(
        json.dumps({"applied_lsn": 1, "resources": {"REX_101": {"available": 5}}}),
        encoding="utf-8",
    )
    (hotel_dir / "HOTEL_wal.log").write_text(
        json.dumps({"lsn": 1, "type": "VOTE_COMMIT", "tx_id": "Tx_1", "resource_id": "REX_101", "after": 4}) + "\n",
        encoding="utf-8",
    )

    with TestClient(create_app(manager=manager, autostart=False)) as client:
        html = client.get("/")
        assert html.status_code == 200
        assert "Student 2 · Resource Managers" in html.text
        assert "Kịch bản Demo" in html.text
        for title in (
            "KB 1 · Happy Path",
            "KB 2 · Rollback",
            "KB 3 · Lock Conflict",
            "KB 4 · Crash READY",
            "KB 5 · LSN REDO",
        ):
            assert title in html.text
        assert "KB 6" not in html.text
        assert "emptyCell.colSpan = 4" in html.text
        assert "clearAllStepTicks()" in html.text
        assert "detectOriginWorkbench()" in html.text
        assert "stepStates[scenario.id] = { ...(stepStates[scenario.id] || {}), [idx]: true }" in html.text
        assert 'sendPrepare("HOTEL", "Tx_401", "REX_101", 1, { ignoreDisconnect: true })' in html.text
        assert 'if (managerData[name].status === "OFFLINE") return;' in html.text

        status = client.get("/workbench/status").json()
        assert status["ok"] is True
        assert set(status["processes"].keys()) == {"MOCK", "AIRLINE", "HOTEL"}

        disk = client.get("/workbench/disk/HOTEL").json()
        assert disk["db_exists"] is True
        assert disk["db"]["resources"]["REX_101"]["available"] == 5
        assert len(disk["wal_lines"]) == 1
        assert disk["torn_tail"] is False

        torn = client.post("/workbench/torn-wal/HOTEL")
        assert torn.status_code == 200
        disk_after = client.get("/workbench/disk/HOTEL").json()
        assert disk_after["torn_tail"] is True
        assert len(disk_after["wal_lines"]) == 1

        assert client.post("/workbench/process/BAD/start").status_code == 400
        assert client.post("/workbench/process/HOTEL/badop").status_code == 400
        assert client.get("/workbench/disk/MOCK").status_code == 400


def test_workbench_process_actions_delegate_to_manager(monkeypatch, tmp_path: Path):
    manager = WorkbenchManager(storage_dir=tmp_path)
    calls = []

    def fake_start(name, wait=True):
        calls.append(("start", name, wait))
        return {"running": True, "pid": 100}

    def fake_kill(name):
        calls.append(("kill", name))
        return {"running": False, "pid": None}

    def fake_restart(name, wait=True):
        calls.append(("restart", name, wait))
        return {"running": True, "pid": 101}

    monkeypatch.setattr(manager, "start", fake_start)
    monkeypatch.setattr(manager, "kill", fake_kill)
    monkeypatch.setattr(manager, "restart", fake_restart)

    with TestClient(create_app(manager=manager, autostart=False)) as client:
        assert client.post("/workbench/process/HOTEL/start").status_code == 200
        assert client.post("/workbench/process/HOTEL/kill").status_code == 200
        assert client.post("/workbench/process/AIRLINE/restart").status_code == 200
        assert calls == [
            ("start", "HOTEL", True),
            ("kill", "HOTEL"),
            ("restart", "AIRLINE", True),
        ]
