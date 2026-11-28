import json
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from resource_managers import rm_engine
from resource_managers.rm_engine import ProtocolError, ResourceManager
from resource_managers.rm_server import create_app
from rm_tools.mock_coord import create_app as create_mock_coord_app


def new_engine(tmp_path: Path, **kwargs) -> ResourceManager:
    return ResourceManager(
        "AIRLINE",
        storage_dir=tmp_path,
        coord_url="http://127.0.0.1:1",
        start_recovery=False,
        **kwargs
    )


def test_api_fsm_statuses_and_idempotency_after_terminal_states(tmp_path):
    app = create_app("AIRLINE", storage_dir=str(tmp_path), start_recovery=False)
    with TestClient(app) as client:
        prepare = {"tx_id": "commit-1", "resource_id": "VN123", "quantity": 1}
        assert client.get("/health").json()["status"] == "READY"
        assert client.post("/prepare", json=prepare).json()["vote"] == "VOTE_COMMIT"
        assert client.post("/prepare", json=prepare).json()["vote"] == "VOTE_COMMIT"
        assert client.post("/prepare", json={**prepare, "quantity": 2}).status_code == 409
        assert client.post("/commit", json={"tx_id": "commit-1"}).json()["status"] == "ACK"
        assert client.post("/commit", json={"tx_id": "commit-1"}).json()["status"] == "ACK"
        assert client.post(
            "/prepare", json={**prepare, "resource_id": "VJ456"}
        ).status_code == 409

        assert client.post(
            "/prepare",
            json={"tx_id": "abort-1", "resource_id": "VN123", "quantity": 1},
        ).json()["vote"] == "VOTE_COMMIT"
        assert client.post("/abort", json={"tx_id": "abort-1"}).status_code == 200
        assert client.post("/abort", json={"tx_id": "abort-1"}).status_code == 200
        assert client.post("/commit", json={"tx_id": "abort-1"}).status_code == 409
        assert client.post(
            "/prepare",
            json={"tx_id": "abort-1", "resource_id": "VN123", "quantity": 2},
        ).status_code == 409
        assert client.post(
            "/prepare",
            json={"tx_id": "abort-1", "resource_id": "VJ456", "quantity": 1},
        ).status_code == 409

        assert client.post("/commit", json={"tx_id": "unknown"}).status_code == 409
        assert client.post("/abort", json={"tx_id": "unknown"}).status_code == 200
        assert client.post("/commit", json={"tx_id": "unknown"}).status_code == 409
        assert client.post("/abort", json={"tx_id": "commit-1"}).status_code == 409
        assert client.post(
            "/prepare",
            json={"tx_id": "invalid", "resource_id": "VN123", "quantity": 0},
        ).status_code == 422
        assert client.post("/prepare", json={"tx_id": "missing"}).status_code == 422
        assert client.post(
            "/chaos/config", json={"delay_ms": -1}
        ).status_code == 422
        assert client.post("/chaos/config", json={}).status_code == 400

        app.state.engine.status = "RECOVERING"
        assert client.post("/prepare", json=prepare).status_code == 503


def test_lock_conflict_abort_never_releases_other_owner(tmp_path):
    engine = new_engine(tmp_path)
    assert engine.prepare_transaction("owner", "VJ456", 1)["vote"] == "VOTE_COMMIT"
    conflict = engine.prepare_transaction("conflict", "VJ456", 1)
    assert conflict["reason"] == "Lock Conflict"
    engine.abort_transaction("conflict")
    assert engine.lock_table == {"VJ456": "owner"}
    engine.abort_transaction("owner")
    assert engine.lock_table == {}


def test_lsn_redo_uses_absolute_after_and_repairs_torn_tail(tmp_path):
    engine = new_engine(tmp_path)
    for tx_id in ("first", "second"):
        assert engine.prepare_transaction(tx_id, "VN123", 1)["vote"] == "VOTE_COMMIT"
        engine.commit_transaction(tx_id)

    records = engine.wal.read_and_repair()
    commits = [row for row in records if row["type"] == "GLOBAL_COMMIT"]
    first, second = commits
    db_path = engine.db_path
    db_path.write_text(
        json.dumps(
            {
                "applied_lsn": first["lsn"],
                "resources": {**engine.resources, "VN123": {**engine.resources["VN123"], "available": 9}},
            }
        ),
        encoding="utf-8",
    )
    with engine.wal.path.open("ab") as stream:
        stream.write(b'{"lsn":999,"type":"GLOBAL_COMMIT"')

    recovered = new_engine(tmp_path)
    assert recovered.resources["VN123"]["available"] == 8
    assert recovered.applied_lsn == second["lsn"]
    assert recovered.tx_history["second"]["state"] == "COMMITTED"
    assert all(row.get("lsn") != 999 for row in recovered.wal.read_and_repair())


def test_phase_one_does_not_wait_for_unreachable_coordinator(tmp_path):
    initial = new_engine(tmp_path)
    initial.prepare_transaction("ready", "VN123", 1)
    started = time.monotonic()
    recovered = ResourceManager(
        "AIRLINE",
        storage_dir=tmp_path,
        coord_url="http://127.0.0.1:1",
        recovery_poll_interval=0.01,
    )
    assert time.monotonic() - started < 1.0
    assert recovered.health()["status"] == "READY"
    time.sleep(0.1)
    assert recovered.lock_table == {"VN123": "ready"}
    recovered.stop_recovery_worker()


def test_http_health_and_503_are_available_during_phase_one(monkeypatch, tmp_path):
    entered = threading.Event()
    release = threading.Event()
    original = ResourceManager._recover_phase_one

    def delayed_recovery(engine):
        entered.set()
        release.wait(timeout=2)
        original(engine)

    monkeypatch.setattr(ResourceManager, "_recover_phase_one", delayed_recovery)
    app = create_app(
        "AIRLINE",
        storage_dir=str(tmp_path),
        start_recovery=False,
        defer_recovery=True,
    )
    engine = app.state.engine
    try:
        assert entered.wait(timeout=1)
        with TestClient(app) as client:
            assert client.get("/health").json()["status"] == "RECOVERING"
            assert client.post(
                "/prepare",
                json={"tx_id": "early", "resource_id": "VN123", "quantity": 1},
            ).status_code == 503
        release.set()
        wait_for(lambda: engine.health()["status"] == "READY")
    finally:
        release.set()


class FakeResponse:
    def __init__(self, decision):
        self.decision = decision

    def raise_for_status(self):
        return None

    def json(self):
        return {"decision": self.decision}


def wait_for(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition not reached before timeout")


def test_phase_two_commit_abort_and_waiting(monkeypatch, tmp_path):
    original = new_engine(tmp_path)
    original.prepare_transaction("commit", "VN123", 1)
    original.prepare_transaction("abort", "VJ456", 1)
    decisions = {"commit": "WAITING", "abort": "WAITING"}
    monkeypatch.setattr(rm_engine.requests, "get", lambda url, timeout: FakeResponse(decisions[url.rsplit("/", 1)[1]]))
    recovered = new_engine(tmp_path, recovery_poll_interval=0.02)
    recovered.start_recovery_worker()
    time.sleep(0.05)
    assert recovered.lock_table == {"VN123": "commit", "VJ456": "abort"}

    decisions["commit"] = "GLOBAL_COMMIT"
    decisions["abort"] = "GLOBAL_ABORT"
    wait_for(lambda: recovered.tx_history["commit"]["state"] == "COMMITTED")
    wait_for(lambda: recovered.tx_history["abort"]["state"] == "ABORTED")
    assert recovered.resources["VN123"]["available"] == 9
    assert recovered.resources["VJ456"]["available"] == 1
    assert recovered.lock_table == {}
    recovered.stop_recovery_worker()


def test_commit_race_between_http_and_recovery_logs_one_decision(monkeypatch, tmp_path):
    original = new_engine(tmp_path)
    original.prepare_transaction("racing", "VN123", 1)
    decisions = {"value": "WAITING"}
    monkeypatch.setattr(
        rm_engine.requests,
        "get",
        lambda url, timeout: FakeResponse(decisions["value"]),
    )
    recovered = new_engine(tmp_path, recovery_poll_interval=0.01)
    recovered.start_recovery_worker()
    barrier = threading.Barrier(2)
    errors = []

    def http_commit():
        try:
            barrier.wait(timeout=1)
            recovered.commit_transaction("racing")
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=http_commit)
    thread.start()
    barrier.wait(timeout=1)
    decisions["value"] = "GLOBAL_COMMIT"
    thread.join(timeout=2)
    wait_for(lambda: recovered.tx_history["racing"]["state"] == "COMMITTED")
    recovered.stop_recovery_worker()
    assert not errors
    assert len([row for row in recovered.wal.read_and_repair() if row["type"] == "GLOBAL_COMMIT"]) == 1
    assert recovered.resources["VN123"]["available"] == 9


def test_one_shot_chaos_flags_reset_and_delay_does_not_block_state(tmp_path):
    engine = new_engine(tmp_path)
    for flag in (
        "crash_before_vote",
        "crash_after_vote_log",
        "crash_after_vote_reply",
        "crash_after_commit_log",
        "drop_response",
    ):
        engine.configure_chaos({flag: True})
        assert engine._take_flag(flag) is True
        assert engine.snapshot()["chaos"][flag] is False

    engine.configure_chaos({"delay_ms": 250})
    request_thread = threading.Thread(target=engine._before_request)
    request_thread.start()
    time.sleep(0.03)
    started = time.monotonic()
    assert engine.snapshot()["status"] == "READY"
    assert time.monotonic() - started < 0.1
    request_thread.join(timeout=1)
    assert engine.snapshot()["chaos"]["delay_ms"] == 250


def test_mock_coordinator_runtime_decisions_and_query_log():
    with TestClient(create_mock_coord_app(default_decision="WAITING")) as client:
        assert client.get("/transaction_status/tx-1").json()["decision"] == "WAITING"
        assert client.post(
            "/mock/decision",
            json={"tx_id": "tx-1", "decision": "GLOBAL_COMMIT"},
        ).status_code == 200
        assert client.get("/transaction_status/tx-1").json()["decision"] == "GLOBAL_COMMIT"
        queries = client.get("/mock/queries").json()["queries"]
        assert [row["decision"] for row in queries] == ["WAITING", "GLOBAL_COMMIT"]
        assert all(row["tx_id"] == "tx-1" and row["client"] for row in queries)
        cors = client.options(
            "/transaction_status/tx-1",
            headers={
                "Origin": "http://localhost",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert cors.headers["access-control-allow-origin"] == "*"


def test_recovery_and_rpc_transitions_are_idempotent_under_contention(tmp_path):
    engine = new_engine(tmp_path)
    engine.prepare_transaction("same", "VN123", 1)
    barrier = threading.Barrier(3)
    failures = []

    def commit():
        barrier.wait()
        try:
            engine.commit_transaction("same")
        except ProtocolError as exc:
            failures.append(exc)

    def recover_commit():
        barrier.wait()
        try:
            engine.commit_transaction("same", source="recovery")
        except ProtocolError as exc:
            failures.append(exc)

    first = threading.Thread(target=commit)
    second = threading.Thread(target=recover_commit)
    first.start()
    second.start()
    barrier.wait()
    first.join(timeout=2)
    second.join(timeout=2)
    assert failures == []
    assert engine.resources["VN123"]["available"] == 9
    assert len([row for row in engine.wal.read_and_repair() if row["type"] == "GLOBAL_COMMIT"]) == 1
