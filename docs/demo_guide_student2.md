# Student 2 standalone demo

Student 2 can demonstrate both Resource Managers (`AIRLINE` and `HOTEL`) without Student 1's Coordinator or Student 3's client/supervisor. Python 3.10+ and the packages in `requirements.txt` are required.

## 1. Demo 100% on the Dashboard (Recommended)

Run **one single command** from the repository root:

```powershell
python -m rm_tools.rm_workbench
```

This starts:
- `rm_tools.mock_coord` on port `8000` (default decision: `WAITING`)
- `resource_managers.rm_server --name AIRLINE --port 8001`
- `resource_managers.rm_server --name HOTEL --port 8002`
- The Student 2 Demo Workbench server on `http://127.0.0.1:8005/` and automatically opens `client_chaos/dashboard/index.html` in your browser.

Inside the **Student 2 · Resource Managers** tab you can drive the entire demo using buttons only (no terminal commands needed during the presentation):
- **Process & Cluster Controls:** `Reset Cluster`, `Start / Restart / Kill` per RM (`AIRLINE`, `HOTEL`, `MOCK`), and `Default: WAITING / COMMIT / ABORT`.
- **Guided Demo Scenarios (1 → 5):** Choose any scenario (`KB 1 · Happy Path`, `KB 2 · Rollback`, `KB 3 · Lock Conflict`, `KB 4 · Crash READY`, `KB 5 · LSN REDO`) and either click each step one by one while explaining to the instructor, or click **`▶ Tự chạy kịch bản`** to watch the full scenario execute automatically with live trace logs.
- **Manual Simulated Coordinator (2PC RPC):** Enter or auto-increment `Tx ID`, select resources (`VN123`, `VJ456`, `REX_101`, `SOLD_OUT_999`), and manually click `Prepare`, `Commit`, `Abort`, `Decision: WAITING/COMMIT/ABORT`, `Prepare Trùng`, `Prepare Khác Qty (409)`, or `Commit Lại (Idempotent)`.
- **Disk Storage Inspector (`Xem file đĩa (DB/WAL)`):** Inspect `*_db.json` and `*_wal.log` directly from disk even when an RM is `OFFLINE` (for proving Scenario 5 `crash_after_commit_log` before restart).

> Only **Student 2 · Resource Managers** is active; the Coordinator (Student 1) and Client/Chaos (Student 3) tabs remain integration placeholders and send no requests. You can also open `client_chaos/dashboard/index.html` directly without `rm_workbench`: RM polling and chaos buttons still work against `:8001` / `:8002`.

## 2. Run the automated CLI scenarios

From the repository root (stop `rm_workbench` or other servers on ports `8000–8002` first):

```powershell
python -m pip install -r requirements.txt
python -m rm_tools.rm_demo
```

The runner starts the mock Coordinator on port 8000 and AIRLINE/HOTEL on
8001/8002, resets local `storage/`, supervises crashes and restarts, and checks
inventory, locks, final states and WAL records. Use `--only 4` to replay one
scenario, or `--pause` to wait for Enter between scenarios. Docker mode uses
only the two RM services in `docker-compose.yml`:

```powershell
python -m rm_tools.rm_demo --docker
```

## 3. Manual terminal demo (PowerShell)

Start three terminals from the repository root. The mock Coordinator is
deliberately separate from the RMs:

```powershell
$env:STORAGE_DIR = ".\storage"
python -m rm_tools.mock_coord --default-decision WAITING
```

```powershell
$env:STORAGE_DIR = ".\storage"
$env:COORD_URL = "http://127.0.0.1:8000"
python -m resource_managers.rm_server --name AIRLINE --port 8001
```

```powershell
$env:STORAGE_DIR = ".\storage"
$env:COORD_URL = "http://127.0.0.1:8000"
python -m resource_managers.rm_server --name HOTEL --port 8002
```

Check health and the initial inventory:

```powershell
Invoke-RestMethod http://127.0.0.1:8001/health
Invoke-RestMethod http://127.0.0.1:8002/state
```

Prepare, decide and commit a flight reservation:

```powershell
$prepare = @{ tx_id = "Manual_001"; resource_id = "VN123"; quantity = 1 } | ConvertTo-Json
Invoke-RestMethod -Method Post http://127.0.0.1:8001/prepare -ContentType "application/json" -Body $prepare
$decision = @{ tx_id = "Manual_001"; decision = "GLOBAL_COMMIT" } | ConvertTo-Json
Invoke-RestMethod -Method Post http://127.0.0.1:8000/mock/decision -ContentType "application/json" -Body $decision
$commit = @{ tx_id = "Manual_001" } | ConvertTo-Json
Invoke-RestMethod -Method Post http://127.0.0.1:8001/commit -ContentType "application/json" -Body $commit
Invoke-RestMethod http://127.0.0.1:8001/state
Invoke-RestMethod "http://127.0.0.1:8001/wal?limit=20"
```

For a business abort, prepare `SOLD_OUT_999` on HOTEL (its vote is
`VOTE_ABORT`), set the mock decision to `GLOBAL_ABORT`, and POST `/abort` to
each participant that prepared. To show lock ownership, prepare `VJ456` with
`Tx_A`, prepare it again with `Tx_B`, then abort `Tx_B`: the lock must still
belong to `Tx_A`.

To demonstrate uncertain-state recovery, arm `crash_after_vote_reply`, prepare
a resource, and restart the RM process. Its WAL restores the READY lock. Keep
the mock's decision at `WAITING` (or stop it): the lock remains held. Set the
decision to `GLOBAL_COMMIT` or `GLOBAL_ABORT` and Phase 2 finalizes the
transaction. View live state and WAL using:

```powershell
Invoke-RestMethod http://127.0.0.1:8001/state
Invoke-RestMethod "http://127.0.0.1:8001/wal?limit=50"
```

Chaos flags are configured through `POST /chaos/config`; for example:

```powershell
$chaos = @{ crash_after_commit_log = $true } | ConvertTo-Json
Invoke-RestMethod -Method Post http://127.0.0.1:8002/chaos/config -ContentType "application/json" -Body $chaos
```

The process exits after logging `GLOBAL_COMMIT`, before replacing the DB.
Restart it and check that `applied_lsn` and inventory show one REDO, not two.
Reset local demo data only after stopping the processes:

```powershell
Remove-Item -Recurse -Force .\storage
```
