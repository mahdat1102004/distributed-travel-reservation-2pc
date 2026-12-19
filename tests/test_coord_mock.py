import asyncio

import httpx
import pytest
from fastapi import HTTPException

from common import config
from coordinator.coord_wal import CoordinatorWAL
from coordinator.tp_monitor import Booking, Monitor

REQUEST = Booking(idempotency_token="abc", flight_id="VN123", flight_qty=1,
                  hotel_id="REX_101", hotel_qty=1)


def health(request):
    airline = httpx.URL(config.AIRLINE_URL)
    server = "AIRLINE" if request.url.netloc == airline.netloc else "HOTEL"
    return httpx.Response(200, json=dict(status="READY", server=server))


def reply(request, **data):
    import json
    tx_id = json.loads(request.content)["tx_id"]
    airline = httpx.URL(config.AIRLINE_URL)
    server = "AIRLINE" if request.url.netloc == airline.netloc else "HOTEL"
    return httpx.Response(200, json=dict(tx_id=tx_id, server=server, **data))


def test_retry_concurrent_duplicate_and_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DECISION_RETRY_INTERVAL", 0.01)
    attempts = []

    def respond(request):
        if request.url.path == "/health":
            return health(request)
        path = request.url.path
        attempts.append(path)
        events = [r["type"] for r in CoordinatorWAL(tmp_path).lines]
        if path == "/abort":
            assert events[-1] == "GLOBAL_ABORT"
            return reply(request, status="ACK")
        if path == "/prepare":
            assert events == ["START_2PC", "WAIT"]
            if attempts.count(path) == 1:
                return httpx.Response(503)
            return reply(request, vote="VOTE_COMMIT", reason="OK")
        assert events[-1] == "GLOBAL_COMMIT"
        if attempts.count(path) == 1:
            return httpx.Response(409)
        if attempts.count(path) == 2:
            return httpx.Response(200, json=dict(tx_id="wrong", status="ACK"))
        return reply(request, status="ACK")

    async def scenario():
        nonlocal monitor
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, fresh = monitor.begin_transaction(REQUEST)
            assert fresh and monitor.transaction_status(tx.tx_id)["decision"] == "WAITING"
            first, second = await asyncio.gather(monitor.end_transaction(tx),
                                                 monitor.end_transaction(tx))
            assert first["status"] == "COMMITTED"
            assert second["status"] == "IN_PROGRESS"
            assert not tx.complete
            await asyncio.wait_for(asyncio.gather(*monitor.tasks), timeout=2)
            assert tx.complete and attempts.count("/commit") == 4
            with pytest.raises(HTTPException):
                await monitor.abort_transaction(tx)
            with monitor.wal.path.open("ab") as f:
                f.write(b'{"lsn":')
            restored = Monitor(CoordinatorWAL(tmp_path), client)
            old, fresh = restored.begin_transaction(REQUEST)
            assert not fresh and old.complete and old.result() == first
            with pytest.raises(HTTPException):
                restored.begin_transaction(REQUEST.model_copy(update={"flight_qty": 2}))
            new, _ = restored.begin_transaction(REQUEST.model_copy(update={"idempotency_token": "b"}))
            assert new.tx_id != old.tx_id
            assert (await restored.abort_transaction(new))["status"] == "ABORTED"
            assert restored.transaction_status("unknown")["decision"] == "GLOBAL_ABORT"
            assert CoordinatorWAL(tmp_path).lines[-1]["presumed"]

    monitor = None
    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["timeout", "invalid", "409", "504", "disconnect"])
def test_failed_vote_aborts_both(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(config, "COORDINATOR_TIMEOUT", 0.15)
    aborts = []

    async def respond(request):
        if request.url.path == "/health":
            return health(request)
        if request.url.path == "/abort":
            aborts.append(request.url)
            return reply(request, status="ACK")
        assert request.url.path == "/prepare"
        if failure == "timeout":
            await asyncio.sleep(10)
        if failure == "disconnect":
            raise httpx.ConnectError("offline")
        if failure == "invalid":
            return httpx.Response(200, json={"vote": "VOTE_COMMIT"})
        return httpx.Response(int(failure))

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, _ = monitor.begin_transaction(REQUEST)
            assert (await monitor.end_transaction(tx))["status"] == "ABORTED"
            assert len(set(aborts)) == 2 and tx.complete

    asyncio.run(scenario())


@pytest.mark.parametrize("ending", [b"", b"\n"])
def test_recover_damaged_commit_and_extra_tail(tmp_path, ending):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("WAIT", "tx")
    wal.append("GLOBAL_COMMIT", "tx", message="ok")
    original = wal.path.read_bytes()
    wal.path.write_bytes(original[:-16] + ending)
    restored = CoordinatorWAL(tmp_path)
    assert restored.lines == wal.lines
    assert wal.path.read_bytes() == original
    wal.path.write_bytes(original + b'{"lsn":' + ending)
    assert CoordinatorWAL(tmp_path).lines == wal.lines
    assert wal.path.read_bytes() == original


def test_restore_last_record_lost_completely(tmp_path):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("WAIT", "tx")
    wal.append("GLOBAL_COMMIT", "tx", message="ok")
    original = wal.path.read_bytes()
    rows = original.splitlines(keepends=True)
    wal.path.write_bytes(b"".join(rows[:2]))
    assert CoordinatorWAL(tmp_path).lines == wal.lines
    assert wal.path.read_bytes() == original
    wal.path.write_bytes(rows[0])  # two records lost, the backup holds only one
    with pytest.raises(ValueError, match="conflicts"):
        CoordinatorWAL(tmp_path)
    assert wal.path.read_bytes() == rows[0]


def test_restore_only_record_lost_completely(tmp_path):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.path.write_bytes(b"")
    assert CoordinatorWAL(tmp_path).lines == wal.lines


def test_new_storage_directories_are_synced(tmp_path, monkeypatch):
    synced = []
    monkeypatch.setattr("coordinator.coord_wal.sync_directory", synced.append)
    target = tmp_path / "a" / "b"
    CoordinatorWAL(target)
    assert synced == [tmp_path / "a", tmp_path, target]
    synced.clear()
    CoordinatorWAL(target)
    assert synced == [target]


def test_never_skip_corrupt_interior_record(tmp_path):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("WAIT", "tx")
    damaged = b"bad\n" + wal.path.read_bytes().splitlines(keepends=True)[1]
    wal.path.write_bytes(damaged)
    with pytest.raises(ValueError, match="interior"):
        CoordinatorWAL(tmp_path)
    assert wal.path.read_bytes() == damaged


def test_legacy_log_without_wait(tmp_path):
    from coordinator.coord_recovery import Registry
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("GLOBAL_COMMIT", "tx", message="ok")
    wal.last.unlink()
    assert Registry(CoordinatorWAL(tmp_path)).transactions["tx"].decision == "GLOBAL_COMMIT"


def test_reject_duplicate_destinations(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "HOTEL_URL", config.AIRLINE_URL)
    with pytest.raises(ValueError, match="distinct"):
        Monitor(CoordinatorWAL(tmp_path), None)


@pytest.mark.parametrize("remove", [("hotel",), ("flight", "hotel")])
def test_incomplete_participants_cannot_commit_or_complete(tmp_path, remove):
    async def respond(request):
        if request.url.path == "/health":
            return health(request)
        assert request.url.path == "/abort"
        return reply(request, status="ACK")

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, _ = monitor.begin_transaction(REQUEST)
            for name in remove:
                del monitor.urls[name]
            assert (await monitor.end_transaction(tx))["status"] == "ABORTED"
            assert [row["type"] for row in monitor.wal.lines] == ["START_2PC", "GLOBAL_ABORT"]
            assert not tx.complete
            for task in list(monitor.tasks):
                task.cancel()
            await asyncio.gather(*monitor.tasks, return_exceptions=True)

    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["prepare", "commit", "abort"])
@pytest.mark.parametrize("identity", ["AIRLINE", None])
def test_reject_inconsistent_optional_identity(tmp_path, monkeypatch, phase, identity):
    monkeypatch.setattr(config, "DECISION_RETRY_INTERVAL", 0.01)
    attempts = 0

    async def respond(request):
        if request.url.path == "/health":
            return health(request)
        nonlocal attempts
        if request.url.path == "/prepare":
            response = reply(request, vote="VOTE_COMMIT", reason="OK")
        else:
            response = reply(request, status="ACK")
        body = response.json()
        if body["server"] == "HOTEL" and request.url.path == "/" + phase:
            attempts += 1
            if attempts == 1:
                body["server"] = identity
                return httpx.Response(200, json=body)
        return response

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, _ = monitor.begin_transaction(REQUEST)
            if phase == "abort":
                result = await monitor.abort_transaction(tx)
            else:
                result = await monitor.end_transaction(tx)
            assert result["status"] == ("COMMITTED" if phase == "commit" else "ABORTED")
            await asyncio.wait_for(asyncio.gather(*monitor.tasks), timeout=2)
            assert attempts == (1 if phase == "prepare" else 2)
            assert tx.complete
            assert [row["type"] for row in monitor.wal.lines].count("TX_COMPLETE") == 1

    asyncio.run(scenario())


def test_conflicting_wal_decision_stops_replay(tmp_path):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("WAIT", "tx")
    wal.append("GLOBAL_COMMIT", "tx", message="ok")
    damaged = wal.path.read_bytes().replace(b"GLOBAL_COMMIT", b"GLOBAL_ABORT")
    wal.path.write_bytes(damaged)
    with pytest.raises(ValueError, match="conflicts"):
        CoordinatorWAL(tmp_path)
    assert wal.path.read_bytes() == damaged


def test_backup_can_lag_after_crash(tmp_path):
    wal = CoordinatorWAL(tmp_path)
    wal.append("START_2PC", "tx", booking=REQUEST.model_dump())
    wal.append("WAIT", "tx")
    previous = wal.last.read_bytes()
    wal.append("GLOBAL_COMMIT", "tx", message="ok")
    wal.last.write_bytes(previous)
    assert CoordinatorWAL(tmp_path).lines == wal.lines


@pytest.mark.parametrize("identity", ["AIRLINE", None])
def test_hotel_health_must_identify_hotel(tmp_path, identity):
    async def respond(request):
        if request.url.path == "/health":
            if health(request).json()["server"] == "HOTEL":
                data = {"status": "READY"}
                if identity:
                    data["server"] = identity
                return httpx.Response(200, json=data)
            return health(request)
        assert request.url.netloc == httpx.URL(config.AIRLINE_URL).netloc
        if request.url.path == "/prepare":
            return reply(request, vote="VOTE_COMMIT", reason="OK")
        assert request.url.path == "/abort"
        return reply(request, status="ACK")

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, _ = monitor.begin_transaction(REQUEST)
            assert (await monitor.end_transaction(tx))["status"] == "ABORTED"
            assert not tx.complete
            for task in list(monitor.tasks):
                task.cancel()
            await asyncio.gather(*monitor.tasks, return_exceptions=True)

    asyncio.run(scenario())


@pytest.mark.parametrize("hotel_vote", ["VOTE_COMMIT", "VOTE_ABORT"])
def test_trace_follows_lecture_format(tmp_path, capsys, hotel_vote):
    def respond(request):
        if request.url.path == "/health":
            return health(request)
        if request.url.path != "/prepare":
            return reply(request, status="ACK")
        response = reply(request, vote="VOTE_COMMIT", reason="OK")
        if response.json()["server"] == "HOTEL":
            return reply(request, vote=hotel_vote, reason="Hotel reply")
        return response

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            monitor = Monitor(CoordinatorWAL(tmp_path), client)
            tx, _ = monitor.begin_transaction(REQUEST)
            await monitor.end_transaction(tx)
            return tx.tx_id

    key = asyncio.run(scenario())
    commit = hotel_vote == "VOTE_COMMIT"
    decision = "GLOBAL_COMMIT" if commit else "GLOBAL_ABORT"
    cause = "Recv VOTE_COMMIT from all" if commit else "Recv VOTE_ABORT"
    expected = [f"[COORD] {key} Started -> Log START_2PC",
                f"[COORD] Multicast VOTE_REQUEST ({key})",
                f"[COORD] Recv {hotel_vote} from HOTEL: Hotel reply ({key})",
                f"[COORD] {cause} -> Log {decision} ({key})",
                f"[COORD] Multicast {decision} ({key})",
                f"[COORD] Recv ACK from all -> Log TX_COMPLETE ({key})",
                f"[SYSTEM] {key} {'Committed' if commit else 'Aborted'} Cleanly."]
    lines = capsys.readouterr().out.splitlines()
    assert [line for line in lines if line in expected] == expected
    assert lines[-1] == expected[-1]


def test_trace_failure_cannot_corrupt_wal(tmp_path, monkeypatch):
    """A redirected Windows console may reject Unicode, and a pipe may be closed."""
    import io
    import sys
    from coordinator.coord_recovery import Registry
    output = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(output, encoding="cp1252"))
    registry = Registry(CoordinatorWAL(tmp_path))
    key = "Tx_\u0110\u1eb7t\n[SYSTEM] fake"
    for _ in range(2):
        assert registry.transaction_status(key)["decision"] == "GLOBAL_ABORT"
    assert output.getvalue().count(b"\n") == 1
    sys.stdout.close()
    assert registry.transaction_status("closed")["decision"] == "GLOBAL_ABORT"
    restored = Registry(CoordinatorWAL(tmp_path))
    assert set(restored.transactions) == {key, "closed"}
    assert len(restored.wal.lines) == 2
