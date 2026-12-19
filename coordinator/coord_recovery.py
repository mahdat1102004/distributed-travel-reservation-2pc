from dataclasses import dataclass

COMMIT = "GLOBAL_COMMIT"
ABORT = "GLOBAL_ABORT"


def trace(text, source="COORD"):
    """Lecture 05 trace. Output problems must never interrupt the protocol."""
    try:
        # Transaction IDs can come from a URL. Keep each event on one ASCII line.
        print(f"[{source}] {text.encode('unicode_escape').decode()}", flush=True)
    except (OSError, ValueError):
        pass


@dataclass
class Transaction:
    tx_id: str
    booking: dict
    decision: str = "WAITING"
    message: str = "Waiting for END_TRANSACTION or votes"
    running: bool = False
    complete: bool = False

    def result(self):
        status = {COMMIT: "COMMITTED", ABORT: "ABORTED", "WAITING": "IN_PROGRESS"}
        return dict(tx_id=self.tx_id, status=status[self.decision], message=self.message)


class Registry:
    def __init__(self, wal):
        self.wal = wal
        self.transactions = {}
        self.tokens = {}
        for row in wal.lines:
            key, event = row["tx_id"], row["type"]
            tx = self.transactions.get(key)
            if event == "START_2PC" and not tx:
                self.register(key, row["booking"])
            elif event == "WAIT" and tx and not tx.running and tx.decision == "WAITING":
                tx.running = True
            elif event == ABORT and not tx and row.get("presumed"):
                self.transactions[key] = Transaction(key, {}, ABORT, row["message"], complete=True)
            elif event in (COMMIT, ABORT) and tx and tx.decision == "WAITING":
                tx.decision, tx.message = event, row["message"]
            elif event == "TX_COMPLETE" and tx and tx.decision != "WAITING" and not tx.complete:
                tx.complete = True
            else:
                raise ValueError(f"Invalid WAL transition {key}: {event}")

        for tx in self.transactions.values():
            if tx.decision == "WAITING":
                self.decide(tx, ABORT, "Recovery without durable decision",
                            "Recovery: no decision in WAL")

    def register(self, key, booking):
        token = booking["idempotency_token"]
        if token in self.tokens:
            raise ValueError("Duplicate token in WAL")
        tx = Transaction(key, booking)
        self.transactions[key] = self.tokens[token] = tx
        return tx

    def decide(self, tx, decision, message, cause):
        if tx.decision != "WAITING":
            raise RuntimeError("Decision already final")
        self.wal.append(decision, tx.tx_id, message=message)
        tx.decision, tx.message = decision, message
        trace(f"{cause} -> Log {decision} ({tx.tx_id})")

    def transaction_status(self, key):
        if key not in self.transactions:
            message = "Presumed abort"
            self.wal.append(ABORT, key, presumed=True, message=message)
            self.transactions[key] = Transaction(key, {}, ABORT, message, complete=True)
            trace(f"Unknown transaction -> Log {ABORT} (presumed) ({key})")
        return dict(tx_id=key, decision=self.transactions[key].decision)
