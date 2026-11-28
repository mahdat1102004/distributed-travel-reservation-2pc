import json
import os
import threading
import time
import traceback
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests

from common import config
from resource_managers.rm_wal import ResourceManagerWAL


CHAOS_DEFAULTS = {
    "crash_before_vote": False,
    "crash_after_vote_log": False,
    "crash_after_vote_reply": False,
    "crash_after_commit_log": False,
    "delay_ms": 0,
    "drop_response": False,
}


class ProtocolError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class ResourceManager:
    def __init__(
        self,
        name: str,
        storage_dir: Optional[Path] = None,
        coord_url: Optional[str] = None,
        recovery_poll_interval: Optional[float] = None,
        start_recovery: bool = True,
        defer_recovery: bool = False,
    ):
        self.name = name.upper()
        self.storage_dir = Path(storage_dir or config.STORAGE_DIR)
        self.coord_url = (coord_url or config.COORD_URL).rstrip("/")
        self.recovery_poll_interval = (
            config.RECOVERY_POLL_INTERVAL
            if recovery_poll_interval is None
            else recovery_poll_interval
        )
        self.directory = self.storage_dir / self.name
        self.directory.mkdir(parents=True, exist_ok=True)
        self.db_path = self.directory / "{}_db.json".format(self.name)
        self.wal = ResourceManagerWAL(self.name, self.storage_dir)
        self.lock = threading.RLock()
        self.status = "RECOVERING"
        self.resources: Dict[str, Dict[str, Any]] = {}
        self.applied_lsn = 0
        self.lock_table: Dict[str, str] = {}
        self.tentative_buffer: Dict[str, Dict[str, Any]] = {}
        self.tx_history: Dict[str, Dict[str, Any]] = {}
        self.vote_records: Dict[str, Dict[str, Any]] = {}
        self.decision_records: Dict[str, Dict[str, Any]] = {}
        self.chaos = dict(CHAOS_DEFAULTS)
        self._recovery_thread: Optional[threading.Thread] = None
        self._boot_thread: Optional[threading.Thread] = None
        self._recovery_stop = threading.Event()
        self._start_recovery_after_boot = start_recovery
        if not defer_recovery:
            self._recover_phase_one()
        if start_recovery and not defer_recovery:
            self.start_recovery_worker()

    def start_background_recovery(self) -> None:
        if self._boot_thread and self._boot_thread.is_alive():
            return

        def boot() -> None:
            try:
                self._recover_phase_one()
            except Exception:
                traceback.print_exc()
                return
            if self._start_recovery_after_boot:
                self.start_recovery_worker()

        self._boot_thread = threading.Thread(
            target=boot,
            name="{}-phase-one-recovery".format(self.name),
            daemon=True,
        )
        self._boot_thread.start()

    def _seed(self) -> Dict[str, Dict[str, Any]]:
        seed_path = Path(__file__).resolve().parents[1] / "common" / "seed_data.json"
        with seed_path.open("r", encoding="utf-8") as stream:
            all_seed = json.load(stream)
        if self.name not in all_seed:
            raise ValueError("No seed inventory configured for {}".format(self.name))
        return all_seed[self.name]

    def _load_database(self) -> None:
        if not self.db_path.exists():
            self.resources = self._seed()
            self.applied_lsn = 0
            self.wal.write_database(self.db_path, self.applied_lsn, self.resources)
            return
        with self.db_path.open("r", encoding="utf-8") as stream:
            content = json.load(stream)
        self.resources = content.get("resources") or self._seed()
        self.applied_lsn = int(content.get("applied_lsn") or 0)

    def _recover_phase_one(self) -> None:
        self._load_database()
        records = self.wal.read_and_repair()
        votes: Dict[str, Dict[str, Any]] = {}
        decisions: Dict[str, Dict[str, Any]] = {}
        latest: Dict[str, Dict[str, Any]] = {}
        for row in records:
            tx_id = row.get("tx_id")
            record_type = row.get("type")
            if not tx_id:
                continue
            if record_type in ("VOTE_COMMIT", "VOTE_ABORT"):
                votes[tx_id] = row
                latest[tx_id] = {
                    "state": "READY" if record_type == "VOTE_COMMIT" else "ABORTED",
                    "resource_id": row.get("resource_id"),
                    "quantity": row.get("quantity"),
                    "vote": record_type,
                    "reason": row.get("reason"),
                }
            elif record_type in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
                decisions[tx_id] = row
                vote = votes.get(tx_id, {})
                latest[tx_id] = {
                    "state": "COMMITTED" if record_type == "GLOBAL_COMMIT" else "ABORTED",
                    "resource_id": row.get("resource_id", vote.get("resource_id")),
                    "quantity": row.get("quantity", vote.get("quantity")),
                    "vote": latest.get(tx_id, {}).get("vote"),
                    "reason": row.get("reason"),
                }

        with self.lock:
            self.vote_records = votes
            self.decision_records = decisions
            self.tx_history = latest
            for tx_id, decision in sorted(
                decisions.items(), key=lambda item: int(item[1].get("lsn") or 0)
            ):
                if (
                    decision.get("type") == "GLOBAL_COMMIT"
                    and int(decision.get("lsn") or 0) > self.applied_lsn
                ):
                    vote = votes.get(tx_id)
                    if vote is None or vote.get("after") is None:
                        raise ValueError("GLOBAL_COMMIT {} has no matching VOTE_COMMIT".format(tx_id))
                    resource_id = vote.get("resource_id")
                    if resource_id not in self.resources:
                        raise ValueError("Committed resource {} is missing".format(resource_id))
                    self.resources[resource_id]["available"] = int(vote["after"])
                    self.applied_lsn = int(decision["lsn"])
                    self.wal.write_database(self.db_path, self.applied_lsn, self.resources)

            for tx_id, history in self.tx_history.items():
                if history["state"] != "READY":
                    continue
                vote = votes[tx_id]
                rid = vote.get("resource_id")
                if rid is None or vote.get("after") is None:
                    raise ValueError("READY transaction {} has incomplete vote record".format(tx_id))
                owner = self.lock_table.get(rid)
                if owner is not None and owner != tx_id:
                    raise ValueError("Multiple READY transactions own resource {}".format(rid))
                self.lock_table[rid] = tx_id
                self.tentative_buffer[tx_id] = {
                    "resource_id": rid,
                    "before": vote.get("before"),
                    "after": vote.get("after"),
                    "quantity": vote.get("quantity"),
                }
            self.status = "READY"
        print("[{}] Phase 1 recovery complete -> READY".format(self.name), flush=True)

    def start_recovery_worker(self) -> None:
        if self._recovery_thread and self._recovery_thread.is_alive():
            return
        self._recovery_thread = threading.Thread(
            target=self._phase_two_loop,
            name="{}-recovery".format(self.name),
            daemon=True,
        )
        self._recovery_thread.start()

    def stop_recovery_worker(self) -> None:
        self._recovery_stop.set()

    def _phase_two_loop(self) -> None:
        while not self._recovery_stop.is_set():
            with self.lock:
                pending = [
                    tx_id
                    for tx_id, history in self.tx_history.items()
                    if history.get("state") == "READY"
                ]
            for tx_id in pending:
                if self._recovery_stop.is_set():
                    break
                try:
                    response = requests.get(
                        "{}/transaction_status/{}".format(self.coord_url, tx_id),
                        timeout=0.5,
                    )
                    response.raise_for_status()
                    decision = response.json().get("decision")
                except requests.RequestException:
                    continue
                if decision == "GLOBAL_COMMIT":
                    self.commit_transaction(tx_id, source="recovery")
                elif decision == "GLOBAL_ABORT":
                    self.abort_transaction(tx_id, source="recovery")
            self._recovery_stop.wait(self.recovery_poll_interval)

    def health(self) -> Dict[str, str]:
        with self.lock:
            return {"status": self.status, "server": self.name}

    def configure_chaos(self, values: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            for key, value in values.items():
                if key not in self.chaos:
                    raise ProtocolError(400, "Unknown chaos option: {}".format(key))
                if value is not None:
                    if key == "delay_ms":
                        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                            raise ProtocolError(400, "delay_ms must be a non-negative integer")
                    elif not isinstance(value, bool):
                        raise ProtocolError(400, "{} must be a boolean".format(key))
                    self.chaos[key] = value
            return dict(self.chaos)

    def _take_flag(self, key: str) -> bool:
        with self.lock:
            value = bool(self.chaos.get(key))
            if value:
                self.chaos[key] = False
            return value

    def _before_request(self, *, prepare: bool = False) -> None:
        with self.lock:
            delay_ms = int(self.chaos.get("delay_ms") or 0)
        if delay_ms:
            time.sleep(delay_ms / 1000.0)
        if prepare and self._take_flag("crash_before_vote"):
            print("[{}] Chaos crash_before_vote -> exit".format(self.name), flush=True)
            os._exit(1)

    def take_drop_response(self) -> bool:
        return self._take_flag("drop_response")

    def schedule_vote_reply_crash(self) -> bool:
        if not self._take_flag("crash_after_vote_reply"):
            return False

        def delayed_exit() -> None:
            time.sleep(0.05)
            os._exit(1)

        threading.Thread(target=delayed_exit, daemon=True).start()
        return True

    def prepare_transaction(self, tx_id: str, resource_id: str, quantity: int) -> Dict[str, str]:
        self._before_request(prepare=True)
        with self.lock:
            history = self.tx_history.get(tx_id)
            print(
                "[{}] Recv VOTE_REQUEST tx={} resource={} quantity={}".format(
                    self.name, tx_id, resource_id, quantity
                ),
                flush=True,
            )
            if self.status != "READY":
                raise ProtocolError(503, "Resource manager is recovering")
            if history is not None:
                if (
                    history.get("resource_id") != resource_id
                    or history.get("quantity") != quantity
                ):
                    raise ProtocolError(409, "tx_id was already used with different parameters")
                return {
                    "tx_id": tx_id,
                    "vote": history.get("vote", "VOTE_ABORT"),
                    "reason": history.get("reason", "Duplicate request"),
                }

            owner = self.lock_table.get(resource_id)
            resource = self.resources.get(resource_id)
            reason = ""
            if owner is not None and owner != tx_id:
                reason = "Lock Conflict"
            elif resource is None:
                reason = "Unknown resource"
            elif int(resource.get("available", 0)) < quantity:
                reason = "Insufficient inventory"

            if reason:
                self.wal.append(
                    "VOTE_ABORT",
                    tx_id,
                    resource_id=resource_id,
                    quantity=quantity,
                    reason=reason,
                )
                self.tx_history[tx_id] = {
                    "state": "ABORTED",
                    "resource_id": resource_id,
                    "quantity": quantity,
                    "vote": "VOTE_ABORT",
                    "reason": reason,
                }
                marker = "{}!".format(reason) if reason == "Lock Conflict" else reason
                print("[{}] {} -> Log VOTE_ABORT -> Reply VOTE_ABORT".format(self.name, marker), flush=True)
                return {"tx_id": tx_id, "vote": "VOTE_ABORT", "reason": reason}

            before = int(resource["available"])
            after = before - quantity
            vote = self.wal.append(
                "VOTE_COMMIT",
                tx_id,
                resource_id=resource_id,
                before=before,
                after=after,
                quantity=quantity,
                reason="Prepared and Locked",
            )
            self.vote_records[tx_id] = vote
            self.tx_history[tx_id] = {
                "state": "READY",
                "resource_id": resource_id,
                "quantity": quantity,
                "vote": "VOTE_COMMIT",
                "reason": "Prepared and Locked",
            }
            self.lock_table[resource_id] = tx_id
            self.tentative_buffer[tx_id] = {
                "resource_id": resource_id,
                "before": before,
                "after": after,
                "quantity": quantity,
            }
            print("[{}] Log VOTE_COMMIT -> Reply VOTE_COMMIT".format(self.name), flush=True)
            if self._take_flag("crash_after_vote_log"):
                print("[{}] Chaos crash_after_vote_log -> exit".format(self.name), flush=True)
                os._exit(1)
            return {"tx_id": tx_id, "vote": "VOTE_COMMIT", "reason": "Prepared and Locked"}

    def commit_transaction(self, tx_id: str, source: str = "http") -> Dict[str, str]:
        if source == "http":
            self._before_request()
        with self.lock:
            history = self.tx_history.get(tx_id)
            if self.status != "READY":
                raise ProtocolError(503, "Resource manager is recovering")
            if history is None:
                raise ProtocolError(409, "Unknown transaction")
            if history.get("state") == "ABORTED":
                raise ProtocolError(409, "Transaction was aborted")
            if history.get("state") == "COMMITTED":
                return {"tx_id": tx_id, "status": "ACK", "note": "Already committed"}
            tentative = self.tentative_buffer.get(tx_id)
            vote = self.vote_records.get(tx_id)
            if tentative is None and vote is None:
                raise ProtocolError(409, "Transaction has no commit vote")
            source_record = tentative or {
                "resource_id": vote.get("resource_id"),
                "after": vote.get("after"),
                "quantity": vote.get("quantity"),
            }
            rid = source_record.get("resource_id")
            after = source_record.get("after")
            if rid not in self.resources or after is None:
                raise ProtocolError(409, "Tentative write is unavailable")

            decision = self.decision_records.get(tx_id)
            if decision is None:
                decision = self.wal.append(
                    "GLOBAL_COMMIT",
                    tx_id,
                    resource_id=rid,
                    before=source_record.get("before", vote.get("before") if vote else None),
                    after=after,
                    quantity=source_record.get("quantity"),
                    reason="Coordinator decision",
                )
                self.decision_records[tx_id] = decision
                print("[{}] Recv GLOBAL_COMMIT -> Log GLOBAL_COMMIT".format(self.name), flush=True)
                if source == "http" and self._take_flag("crash_after_commit_log"):
                    print("[{}] Chaos crash_after_commit_log -> exit".format(self.name), flush=True)
                    os._exit(1)
            decision_lsn = int(decision["lsn"])
            if decision_lsn > self.applied_lsn:
                self.resources[rid]["available"] = int(after)
                self.applied_lsn = decision_lsn
                self.wal.write_database(self.db_path, self.applied_lsn, self.resources)
            self.tentative_buffer.pop(tx_id, None)
            if self.lock_table.get(rid) == tx_id:
                self.lock_table.pop(rid, None)
            history["state"] = "COMMITTED"
            print("[{}] Apply -> Release lock -> Reply ACK".format(self.name), flush=True)
            return {"tx_id": tx_id, "status": "ACK", "note": "Committed"}

    def abort_transaction(self, tx_id: str, source: str = "http") -> Dict[str, str]:
        if source == "http":
            self._before_request()
        with self.lock:
            history = self.tx_history.get(tx_id)
            if self.status != "READY":
                raise ProtocolError(503, "Resource manager is recovering")
            if history is not None and history.get("state") == "COMMITTED":
                raise ProtocolError(409, "Transaction was committed")
            if history is None:
                self.wal.append("GLOBAL_ABORT", tx_id, reason="Unknown transaction presumed abort")
                self.tx_history[tx_id] = {
                    "state": "ABORTED",
                    "resource_id": None,
                    "quantity": None,
                    "vote": None,
                    "reason": "Unknown transaction presumed abort",
                }
                print("[{}] Recv GLOBAL_ABORT -> Log GLOBAL_ABORT -> Reply ACK".format(self.name), flush=True)
                return {"tx_id": tx_id, "status": "ACK", "note": "Unknown transaction aborted"}
            if history.get("state") == "ABORTED":
                return {"tx_id": tx_id, "status": "ACK", "note": "Already aborted"}

            tentative = self.tentative_buffer.get(tx_id, {})
            vote = self.vote_records.get(tx_id, {})
            rid = history.get("resource_id")
            self.wal.append(
                "GLOBAL_ABORT",
                tx_id,
                resource_id=rid,
                before=tentative.get("before", vote.get("before")),
                after=tentative.get("after", vote.get("after")),
                quantity=history.get("quantity"),
                reason="Coordinator decision",
            )
            self.tentative_buffer.pop(tx_id, None)
            if rid is not None and self.lock_table.get(rid) == tx_id:
                self.lock_table.pop(rid, None)
            history["state"] = "ABORTED"
            self.decision_records[tx_id] = {
                "type": "GLOBAL_ABORT",
                "tx_id": tx_id,
            }
            print("[{}] Recv GLOBAL_ABORT -> Rollback -> Release lock -> Reply ACK".format(self.name), flush=True)
            return {"tx_id": tx_id, "status": "ACK", "note": "Aborted"}

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "server": self.name,
                "status": self.status,
                "resources": json.loads(json.dumps(self.resources)),
                "locks": dict(self.lock_table),
                "tentative": json.loads(json.dumps(self.tentative_buffer)),
                "chaos": dict(self.chaos),
                "tx_history": json.loads(json.dumps(self.tx_history)),
                "applied_lsn": self.applied_lsn,
            }

    def read_wal(self, limit: int = 30) -> Dict[str, Any]:
        if limit < 1:
            raise ProtocolError(400, "limit must be positive")
        with self.lock:
            records = self.wal.read_and_repair()
            return {"server": self.name, "lines": records[-limit:]}
