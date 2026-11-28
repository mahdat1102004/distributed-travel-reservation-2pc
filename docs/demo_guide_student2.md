# Student 2 standalone demo

Student 2 can demonstrate both Resource Managers without the project Coordinator
or Student 3's client/supervisor. Python 3.10+ and the packages in
`requirements.txt` are required.

## Run the automated standalone scenarios

From the repository root:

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

## Manual demo (PowerShell)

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
