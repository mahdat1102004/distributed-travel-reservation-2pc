# Student 2 design notes

Each Resource Manager is an independent participant with the states `READY`,
`COMMITTED`, and `ABORTED` persisted/reconstructed per transaction. A successful
prepare makes the decision state `READY`: under one `RLock`, the RM verifies
resource availability and lock ownership, computes an absolute tentative
`after` value, fsyncs `VOTE_COMMIT`, then exposes the lock and staged write.
Conflict, unknown-resource, and insufficient-stock votes are durable
`VOTE_ABORT` records; they do not acquire a lock. A transaction ID retains its
original resource, quantity, and vote after completion so duplicate requests
remain idempotent and parameter changes return HTTP 409.

WAL records use monotonically increasing LSNs and JSON Lines. All vote and
decision records are appended and fsynced before they can be acknowledged.
Commit logs `GLOBAL_COMMIT` before atomically applying the saved absolute
tentative value. The DB is replaced from a fsynced temporary file and stores the
LSN of the last applied commit. If a process fails between the commit record
and DB replacement, startup replays only decisions with `lsn > applied_lsn`,
using the matching vote's `after` value. This makes the redo idempotent and
prevents decrementing inventory twice.

Locks are exclusive and coarse-grained per resource, with a no-wait policy.
Abort releases a lock only when the transaction is its recorded owner.
Startup Phase 1 repairs a torn WAL tail, reconstructs history, redoes committed
records, restores locks/tentative writes for undecided READY transactions, and
then marks the service READY. Phase 2 is a daemon poller: it makes Coordinator
HTTP calls outside the state lock and routes decisions through the same
lock-protected commit/abort transitions as HTTP requests. A missing Coordinator
or `WAITING` keeps the lock; this preserves 2PC safety but intentionally blocks
new work on that resource. Cooperative termination and finer-grained locks are
not implemented.

Chaos controls are RAM-only. Crash flags and response loss are one-shot;
`delay_ms` persists until reset and is slept outside the lock. The standalone
mock Coordinator and scenario runner exercise these failure windows without
depending on the other student modules.
