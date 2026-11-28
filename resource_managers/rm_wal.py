import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional


WAL_FIELDS = (
    "lsn",
    "ts",
    "server",
    "type",
    "tx_id",
    "resource_id",
    "before",
    "after",
    "quantity",
    "reason",
)


class ResourceManagerWAL:
    def __init__(self, server: str, storage_dir: Path):
        self.server = server
        self.directory = Path(storage_dir) / server
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "{}_wal.log".format(server)
        self._next_lsn = 1

    def read_and_repair(self) -> List[Dict[str, Any]]:
        if not self.path.exists():
            return []
        raw = self.path.read_bytes()
        lines = raw.splitlines(keepends=True)
        records: List[Dict[str, Any]] = []
        valid_end = 0
        for index, line in enumerate(lines):
            complete = line.endswith((b"\n", b"\r"))
            try:
                record = json.loads(line.decode("utf-8").strip())
                if not isinstance(record, dict):
                    raise ValueError("WAL entry must be a JSON object")
                if not complete and index == len(lines) - 1:
                    raise ValueError("WAL final entry is not newline-terminated")
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                if index != len(lines) - 1:
                    raise ValueError("Invalid non-final WAL record at line {}".format(index + 1))
                with self.path.open("r+b") as stream:
                    stream.truncate(valid_end)
                    stream.flush()
                    os.fsync(stream.fileno())
                break
            records.append(record)
            valid_end += len(line)
        self._next_lsn = max((int(row.get("lsn") or 0) for row in records), default=0) + 1
        return records

    def append(
        self,
        record_type: str,
        tx_id: str,
        resource_id: Optional[str] = None,
        before: Optional[int] = None,
        after: Optional[int] = None,
        quantity: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> Dict[str, Any]:
        record = {
            "lsn": self._next_lsn,
            "ts": datetime.now().astimezone().isoformat(),
            "server": self.server,
            "type": record_type,
            "tx_id": tx_id,
            "resource_id": resource_id,
            "before": before,
            "after": after,
            "quantity": quantity,
            "reason": reason,
        }
        encoded = (json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        with self.path.open("ab", buffering=0) as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        self._next_lsn += 1
        return record

    def write_database(self, path: Path, applied_lsn: int, resources: Dict[str, Any]) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        payload = {"applied_lsn": applied_lsn, "resources": resources}
        with temporary.open("w", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(str(temporary), str(path))
        if os.name != "nt":
            descriptor = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)


def last_records(records: Iterable[Dict[str, Any]], limit: int) -> List[Dict[str, Any]]:
    return list(records)[-limit:]
