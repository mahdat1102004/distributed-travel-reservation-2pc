import hashlib
import json
import os
from datetime import datetime, timezone


def sync_directory(directory):
    """Make a new or replaced file name durable. Windows cannot fsync a directory."""
    if os.name == "nt":
        return
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class CoordinatorWAL:
    """Single writer. Keep a durable copy of the last acknowledged record."""

    def __init__(self, directory):
        created = [path for path in (directory, *directory.parents) if not path.exists()]
        directory.mkdir(parents=True, exist_ok=True)
        for path in created:
            sync_directory(path.parent)
        self.path = directory / "coord_wal.log"
        self.last = directory / "coord_wal.last"
        self.lines = []
        if self.last.exists() and not self.path.exists():
            raise ValueError("Coordinator WAL missing but backup exists")
        self.path.touch(exist_ok=True)
        with self.path.open("r+b") as stream:
            previous = b""
            while line := stream.readline():
                try:
                    if not line.endswith(b"\n"):
                        raise ValueError("Missing newline")
                    record = json.loads(line)
                except ValueError:
                    offset = stream.tell() - len(line)
                    if stream.read(1):
                        raise ValueError(f"Corrupt interior WAL at byte {offset}")
                    restored = self.repair_tail(previous, line, offset)
                    if not restored:
                        stream.truncate(offset)
                        break
                    # Never truncate a durable decision before restoring its bytes.
                    stream.seek(offset)
                    stream.write(restored)
                    stream.truncate()
                    stream.flush()
                    line = restored
                    record = json.loads(line)
                previous = line
                if record["lsn"] != len(self.lines) + 1:
                    raise ValueError("Broken coordinator WAL sequence")
                self.lines.append(record)
            saved = self.read_last() if self.last.exists() else None
            if saved and saved["offset"] == stream.seek(0, os.SEEK_END):
                # The whole last record is gone. Restore it only if it is the next one.
                record = json.loads(saved["line"])
                if record["lsn"] == len(self.lines) + 1:
                    stream.write(saved["line"].encode())
                    stream.flush()
                    self.lines.append(record)
            os.fsync(stream.fileno())
            sync_directory(directory)
            if saved:
                # A crash after WAL fsync may leave the backup one entry behind.
                # Compare at its own record boundary before replaying any decision.
                stream.seek(saved["offset"])
                if stream.readline() != saved["line"].encode():
                    raise ValueError("Coordinator WAL conflicts with durable backup")

    def read_last(self):
        saved = json.loads(self.last.read_bytes())
        raw = saved["line"].encode()
        if hashlib.sha256(raw).hexdigest() != saved["sha256"]:
            raise ValueError("Damaged WAL backup")
        return saved

    def repair_tail(self, previous, damaged, offset):
        if self.last.exists():
            saved = self.read_last()
            raw = saved["line"].encode()
            if saved["offset"] == offset and raw.startswith(damaged.rstrip(b"\r\n")):
                if json.loads(raw)["lsn"] == len(self.lines) + 1:
                    return raw
            if saved["offset"] + len(raw) == offset and raw == previous:
                # No RPC may use a record until its backup is durable.
                return None
        if not damaged.endswith(b"\n") and not self.last.exists():
            return None  # Legacy WAL without a backup
        raise ValueError(f"Cannot verify damaged WAL at byte {offset}")

    def save_last(self, raw, offset):
        temp = self.last.with_suffix(".last.tmp")
        with temp.open("wb") as stream:
            stream.write(json.dumps(dict(offset=offset, line=raw.decode(),
                                         sha256=hashlib.sha256(raw).hexdigest())).encode())
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, self.last)
        sync_directory(self.last.parent)

    def append(self, event, tx_id, **data):
        record = dict(lsn=len(self.lines) + 1, ts=datetime.now(timezone.utc).isoformat(),
                      server="COORD", type=event, tx_id=tx_id, **data)
        try:
            with self.path.open("ab") as stream:
                raw = (json.dumps(record) + "\n").encode()
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
                self.save_last(raw, stream.tell() - len(raw))
        except OSError:
            # A failed fsync leaves the decision uncertain. Never continue writing.
            os._exit(1)
        self.lines.append(record)
