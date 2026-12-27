# Distributed Travel Reservation System with Two-Phase Commit (2PC)
# Hệ thống đặt vé du lịch phân tán với Two-Phase Commit (2PC)

**Course / Môn học:** INT1405 – Distributed Systems (Semester 1, 2026–2027), PTIT HCM
**Track:** B – Atomic Distributed Transaction System / Hệ thống giao dịch phân tán nguyên tử
**Textbook / Giáo trình:** Tanenbaum & van Steen, *Distributed Systems: Principles and Paradigms* (2nd ed.), Ch. 1 (Sec. 1.3.2, Fig. 1-9, 1-10), Ch. 8 (Sec. 8.5)
**Lectures / Bài giảng:** 01 (Concurrency Transparency), 05 (Transactions, Strict 2PL, 2PC, WAL, Recovery), 11

**Student 1** · [Báo cáo, hướng dẫn chạy và đối chiếu Track B](docs/student1_report.md)

> Each section is written in English first, followed by Vietnamese (**VI**). Technical identifiers (endpoints, field names, log prefixes) are never translated.
> Mỗi mục viết tiếng Anh trước, tiếng Việt (**VI**) sau. Tên kỹ thuật (endpoint, tên trường, tiền tố log) giữ nguyên, không dịch.

---

## 1. Overview / Tổng quan

A customer books a trip made of one flight and one hotel room. The two inventories live in **two independent databases**. A **TP Monitor (2PC Coordinator)** guarantees **all-or-nothing atomicity**: either both reservations commit (`GLOBAL_COMMIT`) or both abort (`GLOBAL_ABORT`), even under concurrency, network retries and process crashes.

The Resource Managers do **not** use SQL `BEGIN/COMMIT`. Each one implements its own exclusive lock table, tentative write buffer, write-ahead log (WAL) with `fsync`, and atomic primary storage, so that the transaction mechanics are visible and testable.

**VI:** Khách hàng đặt một chuyến đi gồm một chuyến bay và một phòng khách sạn. Hai kho dữ liệu nằm trên **hai cơ sở dữ liệu độc lập**. **TP Monitor (Coordinator 2PC)** đảm bảo **tính nguyên tử "tất cả hoặc không gì cả"**: hoặc cả hai đặt chỗ cùng commit (`GLOBAL_COMMIT`), hoặc cả hai cùng abort (`GLOBAL_ABORT`), kể cả khi có tranh chấp đồng thời, truy vấn gửi lại hoặc tiến trình bị sập.

Các Resource Manager **không** dùng `BEGIN/COMMIT` của SQL. Mỗi RM tự cài bảng khóa độc quyền, vùng đệm ghi tạm, nhật ký ghi trước (WAL) với `fsync` và lưu trữ chính ghi nguyên tử, để cơ chế giao dịch có thể quan sát và kiểm thử được.

```text
                  +-------------------+
   Client  -----> |  TP Monitor :8000 |  (2PC Coordinator, coord_wal.log)
 (idempotency)    +---------+---------+
                       |         |
          prepare/commit/abort   prepare/commit/abort
                       |         |
              +--------v--+   +--v---------+
              | AIRLINE   |   | HOTEL      |
              |  :8001    |   |  :8002     |
              | WAL + DB  |   | WAL + DB   |
              +-----------+   +------------+

   Supervisor (start / kill / restart, polls GET /health)
   Chaos Injector (fault injection via POST /chaos/config or kill)
```

### Grading alignment / Đối chiếu thang điểm (Lecture 05)

| Criterion / Tiêu chí | Weight / Tỷ trọng | Where covered / Nơi thực hiện |
|---|---|---|
| 2PC protocol and state machines / Giao thức 2PC và máy trạng thái | 40% | `coordinator/tp_monitor.py`, `resource_managers/rm_engine.py` |
| Stable-storage WAL / WAL trên lưu trữ bền | 30% | `coordinator/coord_wal.py`, `resource_managers/rm_wal.py` |
| Failure injection and log recovery test / Chèn lỗi và kiểm thử phục hồi | 20% | `client_chaos/chaos_injector.py`, `demo_scenarios.py`, scenarios 4–6 |
| 2-page design report / Báo cáo thiết kế 2 trang | 10% | `docs/design_report_2pages.pdf` |

---

## 2. Requirements and Setup / Yêu cầu và cài đặt

* Python **3.10+**
* Packages / Thư viện: `fastapi`, `uvicorn`, `requests`, `pydantic`
* Optional / Tùy chọn: Docker Engine 24+ with Docker Compose v2 (see section 5.1 / xem mục 5.1)

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

---

## 3. Repository Layout and Ownership / Cấu trúc thư mục và phân công

```text
distributed-travel-2pc/
├── README.md                        (Shared / Chung)
├── requirements.txt                 (Shared / Chung)
├── Dockerfile                       (Shared – one image for all services / một image cho mọi service)
├── docker-compose.yml               (Shared – coordinator, airline, hotel + named volumes)
├── .dockerignore                    (Shared – storage/, .venv/, __pycache__/, .git/)
├── common/                          (Shared – frozen on Day 1 / Chốt ngay ngày đầu)
│   ├── config.py                    (ports, timeouts, URLs)
│   ├── schemas.py                   (Pydantic request/response/error schemas)
│   └── seed_data.json               (initial inventory / dữ liệu khởi tạo)
├── coordinator/                     (Student 1 – TP Monitor / 2PC Coordinator)
│   ├── tp_monitor.py                (begin/end/abort_transaction, 2PC state machine, /book)
│   ├── coord_wal.py                 (coordinator WAL, idempotency_token -> tx_id)
│   └── coord_recovery.py            (crash recovery, /transaction_status)
├── resource_managers/               (Student 2 – Airline & Hotel servers)
│   ├── rm_wal.py                    (LSN WAL, torn-tail truncation, fsync, atomic os.replace)
│   ├── rm_engine.py                 (participant FSM, locks, tentative writes, 2-phase recovery)
│   └── rm_server.py                 (sync FastAPI endpoints, --name / --port)
├── rm_tools/                        (Student 2 – standalone demo tooling, no other module needed)
│   ├── mock_coord.py                (controllable mock Coordinator: /transaction_status)
│   ├── rm_demo.py                   (plays Coordinator + supervisor, runs RM scenarios with assertions)
│   └── rm_workbench.py              (optional 1-command launcher for 100%-dashboard solo demo)
├── client_chaos/                    (Student 3 – client, chaos, supervisor, report lead)
│   ├── rpc_client.py                (concurrent bookings with UUID idempotency tokens)
│   ├── chaos_injector.py            (RM and Coordinator fault injection)
│   ├── supervisor.py                (module: start/kill/restart/wait_ready; CLI: `up`)
│   ├── demo_scenarios.py            (10 automated runs with assertions; see section 8)
│   └── dashboard/index.html         (single three-tab dashboard; Student 2 RM tab is standalone; see 8.1)
├── storage/                         (runtime files, git-ignored / file runtime, không commit)
├── tests/                           (standalone mock tests per module)
└── docs/                            (design report, sample traces)
```

| Member / Thành viên | Module | Main responsibilities / Trách nhiệm chính |
|---|---|---|
| Student 1 | Coordinator | `begin_transaction` / `end_transaction` / `abort_transaction`, 2PC coordinator, coordinator WAL, recovery, idempotent `/book`, decision retry, `/health`, Coordinator chaos hooks. **VI:** các hàm nguyên thủy giao dịch, coordinator 2PC, WAL, phục hồi, `/book` idempotent, gửi lại quyết định, chaos của Coordinator |
| Student 2 | Resource Managers | Locks, tentative writes, WAL with LSN, REDO, two-phase recovery, RM chaos hooks, standalone demo tools, and the Resource Managers tab in the shared dashboard. **VI:** khóa, ghi tạm, WAL có LSN, REDO, phục hồi 2 pha, chaos của RM, công cụ demo độc lập và tab Resource Managers trong dashboard chung |
| Student 3 | Client / Chaos / Supervisor | Concurrent client, fault injection, process supervisor, scenario runner, design report lead. **VI:** client đồng thời, chèn lỗi, supervisor, chạy kịch bản, phụ trách báo cáo |

---

## 4. Configuration / Cấu hình

All values live in `common/config.py`. / Mọi giá trị nằm trong `common/config.py`.

| Name / Tên | Default / Mặc định | Meaning / Ý nghĩa |
|---|---|---|
| `COORD_PORT` | 8000 | TP Monitor |
| `AIRLINE_PORT` | 8001 | Airline RM |
| `HOTEL_PORT` | 8002 | Hotel RM |
| `coordinator_timeout` | 5.0 s | Max wait for a vote before `GLOBAL_ABORT` / Chờ vote tối đa trước khi `GLOBAL_ABORT` |
| `chaos_delay` | 1.5 s | Default injected delay, must stay **below** `coordinator_timeout` / Độ trễ chèn mặc định, phải **nhỏ hơn** `coordinator_timeout` |
| `decision_retry_interval` | 1.0 s | Coordinator re-sends `/commit` or `/abort` until ACK / Coordinator gửi lại quyết định đến khi có ACK |
| `recovery_poll_interval` | 1.0 s | RM background polling of `/transaction_status` / RM hỏi lại `/transaction_status` ở luồng nền |
| `BIND_HOST` (env, or `--host`) | `127.0.0.1` | Address every server binds to; **must be `0.0.0.0` inside a container** / Địa chỉ server lắng nghe; **phải là `0.0.0.0` trong container** |
| `STORAGE_DIR` (env) | `./storage` | Root of all WAL/DB files; `/data` in Docker / Thư mục gốc của WAL/DB; `/data` khi chạy Docker |
| `COORD_URL`, `AIRLINE_URL`, `HOTEL_URL` (env) | `http://localhost:800x` | Service URLs; in Docker they use service names (`http://airline:8001`) / URL các service; trong Docker dùng tên service |

Seed inventory / Dữ liệu khởi tạo (`common/seed_data.json`):

| Server | `resource_id` | Name | Available |
|---|---|---|---|
| AIRLINE | `VN123` | Flight SGN -> HAN | 10 |
| AIRLINE | `VJ456` | Last-seat contention flight / Chuyến bay còn 1 ghế | 1 |
| HOTEL | `REX_101` | Standard room / Phòng tiêu chuẩn | 5 |
| HOTEL | `SOLD_OUT_999` | Sold-out room / Phòng hết chỗ | 0 |

---

## 5. Running the System / Chạy hệ thống

Use the supervisor to start everything, or launch manually in separate terminals. The commands are identical on Linux, macOS and Windows (PowerShell/CMD) because name and port are passed as CLI arguments. `rm_server.py` also accepts the environment variables `RM_NAME` and `RM_PORT` as a fallback; CLI arguments take precedence. It must contain an `if __name__ == "__main__":` block that parses `--name` / `--port` and calls `uvicorn.run(...)`.

**VI:** Dùng supervisor để khởi động tất cả, hoặc chạy tay trong các terminal riêng. Lệnh giống nhau trên Linux, macOS và Windows (PowerShell/CMD) vì tên và cổng truyền qua tham số dòng lệnh. `rm_server.py` cũng chấp nhận biến môi trường `RM_NAME`, `RM_PORT` làm phương án dự phòng; tham số dòng lệnh được ưu tiên. File phải có khối `if __name__ == "__main__":` đọc `--name` / `--port` rồi gọi `uvicorn.run(...)`.

```bash
# Terminal 1 – Coordinator
python -m coordinator.tp_monitor

# Terminal 2 – Airline RM
python -m resource_managers.rm_server --name AIRLINE --port 8001

# Terminal 3 – Hotel RM
python -m resource_managers.rm_server --name HOTEL --port 8002

# Terminal 4 – run all verification scenarios / chạy toàn bộ kịch bản kiểm thử
python -m client_chaos.demo_scenarios
```

Quick manual booking / Đặt vé thử bằng tay:

```bash
curl -X POST http://localhost:8000/book -H "Content-Type: application/json" -d '{
  "idempotency_token": "11111111-1111-4111-8111-111111111111",
  "flight_id": "VN123", "flight_qty": 1,
  "hotel_id": "REX_101", "hotel_qty": 1
}'
```

Wait until `GET /health` of each RM returns `"status": "READY"` before sending requests. / Chờ `GET /health` của từng RM trả `"status": "READY"` rồi mới gửi request.

### 5.1 Running with Docker / Chạy bằng Docker

One image runs all three services; Docker Compose starts them on a private network. Inside the network the services reach each other by **service name** (`coordinator`, `airline`, `hotel`), so `common/config.py` must read `COORD_URL`, `AIRLINE_URL`, `HOTEL_URL`, `BIND_HOST` and `STORAGE_DIR` from the environment (defaults keep the local run from section 5 working).

**VI:** Một image chạy cả ba service; Docker Compose khởi động chúng trong một mạng riêng. Trong mạng này các service gọi nhau bằng **tên service** (`coordinator`, `airline`, `hotel`), nên `common/config.py` phải đọc `COORD_URL`, `AIRLINE_URL`, `HOTEL_URL`, `BIND_HOST`, `STORAGE_DIR` từ biến môi trường (giá trị mặc định giữ nguyên cách chạy local ở mục 5).

**`Dockerfile`**

```dockerfile
FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY coordinator ./coordinator
COPY resource_managers ./resource_managers
COPY client_chaos ./client_chaos
CMD ["python", "-m", "coordinator.tp_monitor"]
```

`PYTHONUNBUFFERED=1` is required so the `[COORD]` / `[AIRLINE]` / `[HOTEL]` traces appear immediately in `docker compose logs`. / `PYTHONUNBUFFERED=1` là bắt buộc để trace hiện ngay trong `docker compose logs`.

**`docker-compose.yml`**

```yaml
services:
  coordinator:
    build: .
    command: ["python", "-m", "coordinator.tp_monitor"]
    environment:
      BIND_HOST: 0.0.0.0
      STORAGE_DIR: /data
      AIRLINE_URL: http://airline:8001
      HOTEL_URL: http://hotel:8002
    ports: ["8000:8000"]
    volumes: ["coord_data:/data"]
    restart: "no"
    healthcheck:
      test: ["CMD", "python", "-c", "import json,sys,urllib.request as u; sys.exit(0 if json.load(u.urlopen('http://localhost:8000/health'))['status']=='READY' else 1)"]
      interval: 2s
      timeout: 2s
      retries: 15

  airline:
    build: .
    command: ["python", "-m", "resource_managers.rm_server", "--name", "AIRLINE", "--port", "8001"]
    environment:
      BIND_HOST: 0.0.0.0
      STORAGE_DIR: /data
      COORD_URL: http://coordinator:8000
    ports: ["8001:8001"]
    volumes: ["airline_data:/data"]
    restart: "no"
    healthcheck:
      test: ["CMD", "python", "-c", "import json,sys,urllib.request as u; sys.exit(0 if json.load(u.urlopen('http://localhost:8001/health'))['status']=='READY' else 1)"]
      interval: 2s
      timeout: 2s
      retries: 15

  hotel:
    build: .
    command: ["python", "-m", "resource_managers.rm_server", "--name", "HOTEL", "--port", "8002"]
    environment:
      BIND_HOST: 0.0.0.0
      STORAGE_DIR: /data
      COORD_URL: http://coordinator:8000
    ports: ["8002:8002"]
    volumes: ["hotel_data:/data"]
    restart: "no"
    healthcheck:
      test: ["CMD", "python", "-c", "import json,sys,urllib.request as u; sys.exit(0 if json.load(u.urlopen('http://localhost:8002/health'))['status']=='READY' else 1)"]
      interval: 2s
      timeout: 2s
      retries: 15

volumes:
  coord_data:
  airline_data:
  hotel_data:
```

Design choices / Các lựa chọn thiết kế:

* **`restart: "no"`** – a chaos crash (`os._exit(1)`) must leave the container stopped, so the demo controls when recovery starts and Scenario 6 can show the blocked state. Do not use `restart: always`. / Sập do chaos phải để container dừng hẳn để demo kiểm soát thời điểm phục hồi và Scenario 6 thấy được trạng thái bị chặn; không dùng `restart: always`.
* **Named volumes, not bind mounts** – the WAL and `db.json` must survive `kill` / `start`, and `fsync` is only meaningful on a Linux filesystem inside Docker's VM (bind mounts on Windows/macOS go through a file-sharing layer with weaker guarantees). / Dùng named volume thay vì bind mount để WAL và `db.json` còn nguyên qua `kill` / `start`, và `fsync` chỉ có ý nghĩa trên filesystem Linux trong VM của Docker (bind mount trên Windows/macOS đi qua lớp chia sẻ file nên đảm bảo yếu hơn).
* **No `depends_on`** – the Coordinator and RMs must tolerate each other being down (that is what the recovery logic is for); clients and the supervisor wait on `/health` instead. / Không dùng `depends_on` vì Coordinator và RM phải chịu được việc bên kia chưa chạy; client và supervisor chờ `/health`.
* `docker compose kill` sends `SIGKILL` (same effect as `kill -9`): the process dies without cleanup, but the OS page cache is not lost, so it models a process crash, not a real power failure. / `docker compose kill` gửi `SIGKILL` (giống `kill -9`): tiến trình chết không dọn dẹp nhưng page cache của hệ điều hành không mất, nên mô phỏng sập tiến trình chứ không phải mất điện thật.

Commands / Lệnh:

```bash
docker compose up --build -d          # build and start all services / build và chạy tất cả
docker compose ps                     # wait until all show "healthy" / chờ đến khi đều "healthy"
docker compose logs -f coordinator airline hotel   # live 2PC trace / trace 2PC trực tiếp

python -m client_chaos.rpc_client --n 5 --flight VJ456              # concurrent bookings from the host / đặt đồng thời từ máy host
python -m client_chaos.chaos_injector HOTEL crash_after_vote_log    # arm a fault / bật lỗi

docker compose kill hotel             # manual crash / sập thủ công
docker compose start hotel            # restart, triggers WAL recovery / khởi động lại, kích hoạt phục hồi WAL

docker compose down                   # stop, keep data / dừng, giữ dữ liệu
docker compose down -v                # stop and wipe all volumes (full reset) / dừng và xóa toàn bộ dữ liệu
```

The client and the chaos injector only use HTTP, so they also work against the containers through the published ports `8000`–`8002`. `demo_scenarios.py` manages **local processes** only: stop the containers before running it, because it needs the same ports. / Client và công cụ chèn lỗi chỉ dùng HTTP nên chạy được với container qua các cổng đã publish `8000`–`8002`. `demo_scenarios.py` chỉ quản lý **tiến trình cục bộ**: hãy dừng container trước khi chạy vì nó dùng cùng các cổng đó.

---

## 6. Protocol Design / Thiết kế giao thức

### 6.1 Participant state machine / Máy trạng thái của Participant (per `tx_id`)

States / Trạng thái: `INIT`, `READY`, `COMMITTED`, `ABORTED`.

| From | Event | To | Actions / Hành động |
|---|---|---|---|
| `INIT` | `VOTE_REQUEST`, valid and unlocked / hợp lệ và chưa bị khóa | `READY` | Lock resource, stage tentative write, log `VOTE_COMMIT` + `fsync`, reply `VOTE_COMMIT` |
| `INIT` | `VOTE_REQUEST`, conflict / no stock / unknown resource | `ABORTED` | Log `VOTE_ABORT` + `fsync`, reply `VOTE_ABORT` |
| `READY` | `GLOBAL_COMMIT` | `COMMITTED` | Log `GLOBAL_COMMIT` + `fsync`, apply to DB, release lock, reply `ACK` |
| `READY` | `GLOBAL_ABORT` | `ABORTED` | Log `GLOBAL_ABORT` + `fsync`, discard tentative write, release lock, reply `ACK` |

`READY` is the **uncertain window**: the RM has promised to commit and must hold its lock until it learns the decision.
**VI:** `READY` là **cửa sổ không chắc chắn**: RM đã hứa commit nên phải giữ khóa cho đến khi biết quyết định.

### 6.2 Coordinator (TP Monitor)

1. Log `START_2PC` (with `idempotency_token -> tx_id`) and `fsync`.
2. Send `VOTE_REQUEST` (`POST /prepare`) to both RMs.
3. If both vote `VOTE_COMMIT`, log `GLOBAL_COMMIT`; otherwise (or on timeout) log `GLOBAL_ABORT`, with `fsync` **before** sending any decision.
4. Send the decision to both RMs and **retry until each RM ACKs**. When **both** RMs have ACKed, log `TX_COMPLETE` (`fsync`). After a restart, only transactions with a decision but **no** `TX_COMPLETE` are re-sent, so old history is never replayed.

**VI:** (1) Ghi `START_2PC` kèm `idempotency_token -> tx_id` và `fsync`. (2) Gửi `VOTE_REQUEST` (`POST /prepare`) tới cả hai RM. (3) Cả hai `VOTE_COMMIT` thì ghi `GLOBAL_COMMIT`, ngược lại (hoặc quá hạn) ghi `GLOBAL_ABORT`, có `fsync` **trước** khi gửi bất kỳ quyết định nào. (4) Gửi quyết định cho hai RM và **thử lại đến khi RM trả ACK**. Khi **cả hai** RM đã ACK, ghi `TX_COMPLETE` (`fsync`). Sau khi khởi động lại, chỉ gửi lại các giao dịch đã có quyết định nhưng **chưa có** `TX_COMPLETE`, nên lịch sử cũ không bị gửi lại.

Reaction to RM responses / Phản ứng với phản hồi của RM:

| RM response | Coordinator behaviour / Hành vi của Coordinator |
|---|---|
| `503` on `/prepare` | Retry with back-off until `coordinator_timeout`, then treat as `VOTE_ABORT` / Thử lại có back-off đến hết `coordinator_timeout`, rồi coi là `VOTE_ABORT` |
| `409` on `/prepare` | Client bug: abort the transaction / Lỗi phía client: abort giao dịch |
| `409` on `/commit` or `/abort` | Protocol violation: log an error, never treat as ACK / Vi phạm giao thức: ghi lỗi, không coi là ACK |
| `504`, timeout, connection error | Abort on prepare failure by default. Set `COORD_RETRY_TRANSPORT=1` to retry until the vote deadline. Phase 2 always retries until ACK. / Mặc định hủy khi prepare gặp lỗi này. Đặt `COORD_RETRY_TRANSPORT=1` để thử lại đến hạn. Pha 2 luôn thử lại tới ACK. |

Client lookup / Tra cứu chỉ đọc cho client: `GET /transactions/{tx_id}` (404 nếu chưa BEGIN). RM inquiry / RM hỏi quyết định: `GET /transaction_status/{tx_id}`. Coordinator lưu `WAIT` trước prepare. Giữ `coord_wal.last` cùng `coord_wal.log` khi sao lưu.

### 6.3 Safety invariants / Các bất biến an toàn

1. **Atomicity:** no transaction is committed on one RM and aborted on the other. / Không giao dịch nào commit ở RM này mà abort ở RM kia.
2. **Decision durability:** any decision returned to an RM (including a presumed abort) is already in the Coordinator WAL. / Mọi quyết định đã trả cho RM (kể cả presumed abort) đều đã nằm trong WAL của Coordinator.
3. **WAL-first:** every state change is logged and `fsync`ed **before** the network reply and **before** the primary DB is modified. / Mọi thay đổi trạng thái được ghi log và `fsync` **trước** khi trả lời qua mạng và **trước** khi sửa DB chính.
4. **Lock ownership:** `/abort` releases `lock_table[resource_id]` only if `lock_table.get(resource_id) == tx_id`. Unknown or conflict-aborted transactions never release another transaction's lock. / `/abort` chỉ nhả khóa nếu chủ khóa đúng là `tx_id`; giao dịch lạ hoặc bị abort do xung đột không bao giờ nhả khóa của giao dịch khác.
5. **Idempotency:** repeated `/prepare`, `/commit`, `/abort` with the same `tx_id` never lock twice or deduct twice. / Gọi lặp không khóa hai lần, không trừ kho hai lần.
6. **Atomic transitions:** every transition is one lock-protected method that **re-reads `tx_history[tx_id]` after acquiring the lock**. / Mọi chuyển trạng thái là một hàm chạy dưới khóa và **đọc lại `tx_history[tx_id]` sau khi lấy khóa**.
7. **No blocking work under lock:** `delay_ms` sleeps and Coordinator HTTP calls happen **outside** the RM lock. / Không `sleep` hay gọi HTTP khi đang giữ khóa của RM.
8. **Unique `tx_id`:** a `tx_id` is never reused, even after a Coordinator restart (see 6.4). / `tx_id` không bao giờ bị dùng lại, kể cả sau khi Coordinator khởi động lại (xem 6.4).

### 6.4 Coordinator `GET /transaction_status/{tx_id}` and recovery / Quyết định trạng thái và phục hồi của Coordinator

1. `GLOBAL_COMMIT` or `GLOBAL_ABORT` already in the WAL: return it. / Đã có quyết định trong WAL: trả quyết định đó.
2. Transaction is active (`WAIT`) in RAM: return `WAITING`, or log `GLOBAL_ABORT` (`fsync`) first and then return it. Never answer "abort" without logging it. / Đang `WAIT` trong RAM: trả `WAITING`, hoặc ghi `GLOBAL_ABORT` (`fsync`) rồi mới trả. Không bao giờ trả "abort" mà chưa ghi log.
3. Neither in RAM nor decided in the WAL: return `GLOBAL_ABORT` (Presumed Abort). / Không có trong RAM và chưa có quyết định trong WAL: trả `GLOBAL_ABORT` (Presumed Abort).

**Coordinator recovery:** on boot, for every `START_2PC` without a decision, log `GLOBAL_ABORT` **before** the HTTP endpoints are opened. For every decided transaction **without a `TX_COMPLETE` record**, resume sending the decision. Completed transactions stay in the WAL, so `/transaction_status` can still answer for them.
**VI:** Khi khởi động, với mọi `START_2PC` chưa có quyết định, ghi `GLOBAL_ABORT` **trước khi** mở endpoint HTTP. Với mọi giao dịch đã quyết định nhưng **chưa có bản ghi `TX_COMPLETE`**, tiếp tục gửi quyết định. Giao dịch đã hoàn tất vẫn nằm trong WAL nên `/transaction_status` vẫn trả lời được.

**`tx_id` generation:** if sequential ids (`Tx_101`, `Tx_102`, ...) are used, the counter **must be restored as `max(tx number in coord_wal.log) + 1`** during recovery; otherwise a restarted Coordinator would reuse `Tx_101` and collide with the RM's `tx_history`. A `uuid4`-based id is an acceptable alternative.
**VI:** Nếu dùng mã tuần tự (`Tx_101`, `Tx_102`...), bộ đếm **phải được khôi phục thành `max(số tx trong coord_wal.log) + 1`** khi recovery; nếu không, Coordinator khởi động lại sẽ dùng lại `Tx_101` và đụng `tx_history` của RM. Dùng `uuid4` cũng được.

### 6.5 Resource Manager storage / Lưu trữ của Resource Manager

**WAL** (`storage/<server>/<server>_wal.log`, JSON Lines, append-only):

```json
{"lsn": 1, "ts": "2026-11-26T21:30:00", "server": "AIRLINE", "type": "VOTE_COMMIT",
 "tx_id": "Tx_101", "resource_id": "VN123", "before": 10, "after": 9,
 "quantity": 1, "reason": "Prepared and Locked"}
```

* `type` is one of `VOTE_COMMIT`, `VOTE_ABORT`, `GLOBAL_COMMIT`, `GLOBAL_ABORT`.
* `VOTE_COMMIT` and `VOTE_ABORT` always carry the `resource_id` and `quantity` **copied from the request** (even when the resource does not exist), so duplicate-`/prepare` checks work after an abort too. `before` and `after` are `null` for `VOTE_ABORT`. `GLOBAL_ABORT` for a transaction the RM never saw has all of `resource_id`, `before`, `after`, `quantity` set to `null`. Parsers must tolerate `null`. / `VOTE_COMMIT` và `VOTE_ABORT` luôn mang `resource_id` và `quantity` **sao chép từ request** (kể cả khi tài nguyên không tồn tại), nhờ đó kiểm tra `/prepare` trùng vẫn đúng sau khi abort. `before` và `after` là `null` với `VOTE_ABORT`. `GLOBAL_ABORT` cho giao dịch RM chưa từng thấy có cả bốn trường `resource_id`, `before`, `after`, `quantity` là `null`. Parser phải chịu được `null`.
* `after` is an **absolute** value (`before - quantity`) taken from `tentative_buffer` (or from the matching `VOTE_COMMIT` during recovery), never recomputed from the current DB. This makes REDO idempotent. / `after` là giá trị **tuyệt đối** lấy từ `tentative_buffer` (hoặc từ `VOTE_COMMIT` tương ứng khi recovery), không tính lại từ DB hiện tại, nhờ đó REDO idempotent.

**Primary DB / DB chính** (`storage/<server>/<server>_db.json`), one file written atomically / một file ghi nguyên tử:

```json
{"applied_lsn": 7, "resources": {"VN123": {"name": "Flight SGN -> HAN", "available": 9, "price": 1500000}}}
```

`applied_lsn` is the LSN of the last **`GLOBAL_COMMIT`** record applied. The file is written as `.tmp` + `fsync` + `os.replace`, followed by an `fsync` of the directory. / `applied_lsn` là LSN của record **`GLOBAL_COMMIT`** cuối cùng đã áp dụng. File được ghi qua `.tmp` + `fsync` + `os.replace`, sau đó `fsync` thư mục.

### 6.6 Commit handler order / Thứ tự xử lý `/commit`

1. Re-check `tx_history[tx_id]` under the lock. / Kiểm tra lại `tx_history[tx_id]` dưới khóa.
2. Append `GLOBAL_COMMIT` to the WAL and `fsync`. *(crash point / điểm sập: `crash_after_commit_log`)*
3. Update `available` and `applied_lsn`, write `.tmp`, `fsync`, `os.replace`, `fsync` directory. / Cập nhật `available` và `applied_lsn`, ghi `.tmp`, `fsync`, `os.replace`, `fsync` thư mục.
4. Remove from `tentative_buffer`, release lock (ownership check), set `COMMITTED`, reply `ACK`. / Xóa khỏi `tentative_buffer`, nhả khóa (kiểm tra chủ khóa), đặt `COMMITTED`, trả `ACK`.

### 6.7 Two-phase startup recovery / Phục hồi khởi động 2 pha

**Phase 1 – synchronous / Pha 1 – đồng bộ** (HTTP not serving, `/health` = `RECOVERING`):

1. Read the WAL, truncating a torn (incomplete) last line. / Đọc WAL, cắt dòng cuối bị dở.
2. Rebuild `tx_history[tx_id]` = state **plus `(resource_id, quantity)`** taken from the `VOTE_COMMIT` / `VOTE_ABORT` record. / Dựng lại `tx_history[tx_id]` gồm trạng thái **và cặp `(resource_id, quantity)`** lấy từ record `VOTE_COMMIT` / `VOTE_ABORT`.
3. REDO: replay `GLOBAL_COMMIT` records with `lsn > applied_lsn` in ascending LSN order (join with `VOTE_COMMIT` by `tx_id` to get `after`). / REDO các record `GLOBAL_COMMIT` có `lsn > applied_lsn` theo thứ tự LSN tăng dần (ghép với `VOTE_COMMIT` theo `tx_id` để lấy `after`).
4. For transactions with `VOTE_COMMIT` but no decision (`READY`): restore `lock_table` and `tentative_buffer`. / Với giao dịch có `VOTE_COMMIT` nhưng chưa có quyết định (`READY`): khôi phục `lock_table` và `tentative_buffer`.
5. Mark `/health` as `READY`. / Đặt `/health` là `READY`.

Transactions that never logged `VOTE_COMMIT` are `ABORTED`; nothing is held for them. / Giao dịch chưa từng ghi `VOTE_COMMIT` là `ABORTED`, không giữ gì.

**Phase 2 – background thread / Pha 2 – luồng nền:** for each `READY` transaction, call `GET /transaction_status/{tx_id}` (outside the lock). On `GLOBAL_COMMIT` or `GLOBAL_ABORT`, finalize through the same lock-protected `commit_transaction` / `abort_transaction` used by incoming RPCs. On `WAITING` or an unreachable Coordinator, keep the lock and poll again.
**VI:** Với mỗi giao dịch `READY`, gọi `GET /transaction_status/{tx_id}` (ngoài khóa). Có `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT` thì hoàn tất qua cùng các hàm `commit_transaction` / `abort_transaction` có khóa như RPC đến. Nếu `WAITING` hoặc không liên lạc được Coordinator thì giữ khóa và hỏi lại.

### 6.8 Lock policy / Chính sách khóa

Exclusive lock per `resource_id` with a **No-Wait** policy: a conflicting `/prepare` immediately votes `VOTE_ABORT` (`Lock Conflict`).
**VI:** Khóa độc quyền theo `resource_id` với chính sách **No-Wait**: `/prepare` bị xung đột lập tức `VOTE_ABORT` (`Lock Conflict`).

*Known limitations / Hạn chế đã biết:* the lock is coarse (per flight / room type), so concurrent bookings are blocked even if `available > 1`. Two transactions locking Airline and Hotel in opposite order can both abort (mild livelock), acceptable for the demo. A production design would use per-seat locks or optimistic reservation counters. / Khóa thô (theo chuyến bay / loại phòng) nên chặn đặt chỗ đồng thời dù `available > 1`. Hai giao dịch khóa Airline và Hotel theo thứ tự ngược nhau có thể cùng abort (livelock nhẹ), chấp nhận được cho demo. Bản production nên dùng khóa theo từng ghế/phòng hoặc bộ đếm đặt chỗ lạc quan.

### 6.9 Blocking and the termination protocol / Chặn và giao thức kết thúc (Tanenbaum Sec. 8.5)

When the Coordinator crashes after the participants have voted, a participant in `READY` cannot decide on its own. Two resolutions exist:

1. **Block until the Coordinator recovers (implemented).** The RM keeps its exclusive lock and polls `GET /transaction_status/{tx_id}` until it receives a decision. Simple and safe, at the cost of availability: the locked resource rejects other bookings with `Lock Conflict` while the Coordinator is down (Scenario 6).
2. **Cooperative termination (not implemented, future work).** A blocked participant `P` asks another participant `Q`: if `Q` is `COMMITTED`, `P` commits; if `Q` is `ABORTED` or still `INIT`, `P` aborts; only if `Q` is also `READY` does `P` keep blocking. This reduces but does not eliminate blocking; 2PC remains a blocking protocol (three-phase commit would be needed).

**VI:** Khi Coordinator sập sau khi các participant đã bỏ phiếu, participant ở `READY` không thể tự quyết định. Có hai cách: (1) **chặn chờ Coordinator hồi phục (đã cài)**: RM giữ khóa và hỏi `GET /transaction_status/{tx_id}` đến khi có quyết định; đơn giản và an toàn nhưng giảm tính sẵn sàng (Scenario 6). (2) **Kết thúc hợp tác (chưa cài, hướng mở rộng)**: participant `P` hỏi participant `Q`: `Q` đã `COMMITTED` thì `P` commit; `Q` đã `ABORTED` hoặc còn `INIT` thì `P` abort; chỉ khi `Q` cũng `READY` thì `P` tiếp tục chờ. Cách này giảm nhưng không loại bỏ hiện tượng chặn; 2PC vẫn là giao thức có chặn (cần 3PC để loại bỏ). Báo cáo thiết kế cần nêu rõ lựa chọn này và nhắc cách (2) như phần mở rộng.

---

## 7. API Reference / Tài liệu API

### 7.1 Resource Manager (`:8001` Airline, `:8002` Hotel)

| Method and path | Request | Success / Thành công | Errors / Lỗi |
|---|---|---|---|
| `GET /health` | – | `200 {"status": "READY" \| "RECOVERING", "server": "AIRLINE"}` | – |
| `POST /prepare` | `{"tx_id", "resource_id", "quantity"}` | `200 {"tx_id", "vote": "VOTE_COMMIT" \| "VOTE_ABORT", "reason"}` | `400/422` invalid payload (`quantity <= 0`); `409` same `tx_id` with different `resource_id` or `quantity`; `503` still in Phase 1 |
| `POST /commit` | `{"tx_id"}` | `200 {"tx_id", "status": "ACK", "note"}` | `409` tx is `ABORTED`, or unknown (never prepared); `503` in Phase 1 |
| `POST /abort` | `{"tx_id"}` | `200 {"tx_id", "status": "ACK", "note"}` (also for unknown tx / cả với tx lạ) | `409` tx is `COMMITTED`; `503` in Phase 1 |
| `POST /chaos/config` | see below / xem bên dưới | `200 {"status": "UPDATED", "config": {...}}` | `400` invalid payload |
| `GET /state` | – | `200` locks, tentative writes, resources, chaos config (consistent snapshot / ảnh chụp nhất quán) | – |
| `GET /wal?limit=30` | – | `200 {"server", "lines": [...]}` | – |

The Coordinator checks `GET /health` for the expected server and READY status before each prepare, commit or abort. It checks the transaction ID on every vote and ACK. Student 2's original responses work without a server field.

Coordinator xác minh tên dịch vụ qua `GET /health` trước mỗi RPC của 2PC. Dùng hai URL cố định, mỗi URL trỏ tới đúng một RM. Không cần nâng cấp Student 2.

Repeated `/commit` on a `COMMITTED` tx and repeated `/abort` on an `ABORTED` tx return `200 ACK` with no side effect. A duplicate `/prepare` with identical parameters returns the original vote. The `409` check (same `tx_id`, different `resource_id` or `quantity`) must also work **after** the transaction is `COMMITTED` or `ABORTED`, even though `tentative_buffer[tx_id]` is gone, so `tx_history[tx_id]` stores `(state, resource_id, quantity)` and is rebuilt that way in recovery Phase 1. / `/commit` lặp trên tx đã `COMMITTED` và `/abort` lặp trên tx đã `ABORTED` trả `200 ACK`, không tác dụng phụ. `/prepare` trùng với cùng tham số trả lại phiếu bầu ban đầu. Việc kiểm tra `409` (cùng `tx_id` nhưng khác `resource_id` hoặc `quantity`) phải đúng cả **sau khi** giao dịch đã `COMMITTED` hoặc `ABORTED`, dù `tentative_buffer[tx_id]` đã bị xóa; vì vậy `tx_history[tx_id]` lưu `(trạng thái, resource_id, quantity)` và được dựng lại như thế ở Pha 1 của recovery.

**Chaos configuration / Cấu hình chaos** (RAM only, so a restart never crash-loops / chỉ lưu trong RAM nên restart không bị sập lặp). The four `crash_*` flags and `drop_response` are **one-shot**: they reset to `false` after firing. `delay_ms` stays active on every request until reset to `0`. / Bốn cờ `crash_*` và `drop_response` là **one-shot**: tự reset về `false` sau khi bắn. `delay_ms` có hiệu lực với mọi request cho đến khi đặt lại `0`.

```json
{
  "crash_before_vote": false,
  "crash_after_vote_log": false,
  "crash_after_vote_reply": false,
  "crash_after_commit_log": false,
  "delay_ms": 0,
  "drop_response": false
}
```

| Flag | Crash / fault point / Điểm sập hoặc lỗi | Expected outcome / Kết quả kỳ vọng |
|---|---|---|
| `crash_before_vote` | `os._exit(1)` before anything is logged / trước khi ghi bất kỳ log nào | Coordinator times out and aborts / Coordinator quá hạn và abort |
| `crash_after_vote_log` | After `VOTE_COMMIT` is `fsync`ed, before the reply / sau khi `fsync` `VOTE_COMMIT`, trước khi trả lời | Coordinator never gets the vote and aborts; recovered RM learns `GLOBAL_ABORT` |
| `crash_after_vote_reply` | After the `VOTE_COMMIT` response is returned, from a background task that sleeps ~50 ms before `os._exit(1)` (best effort) / sau khi đã trả `VOTE_COMMIT`, từ tác vụ nền `sleep` ~50 ms rồi `os._exit(1)` (cố gắng tối đa) | Coordinator normally receives the vote and may commit; if the reply is lost it behaves like `crash_after_vote_log`. **Assertions must accept both paths** as long as the result is atomic. / Assertion phải chấp nhận cả hai nhánh miễn kết quả nguyên tử |
| `crash_after_commit_log` | After `GLOBAL_COMMIT` is `fsync`ed, before `os.replace` / sau khi `fsync` `GLOBAL_COMMIT`, trước `os.replace` | Restart replays the commit via LSN REDO / Khởi động lại REDO theo LSN |
| `delay_ms` | Sleep (outside the lock) before processing / ngủ (ngoài khóa) trước khi xử lý | Must stay below `coordinator_timeout` unless testing timeouts |
| `drop_response` | **One-shot.** Operation fully executed and logged first, then the connection is closed (or `504`) instead of the normal reply / thao tác được thực thi và ghi log xong, rồi đóng kết nối (hoặc `504`) thay vì trả lời bình thường | `/prepare`: the Coordinator aborts by default, or retries with `COORD_RETRY_TRANSPORT=1`. `/commit`, `/abort`: it always retries and the RM takes the idempotent path / `/prepare`: mặc định abort, hoặc thử lại nếu đặt `COORD_RETRY_TRANSPORT=1`. `/commit`, `/abort`: luôn thử lại, RM trả kết quả ban đầu |

**Targeting note / Lưu ý nhắm mục tiêu:** `drop_response` is a one-shot flag shared by all endpoints, so if it is armed before `/book` it fires on the first request it meets, which is `/prepare`, not `/commit`. To prove `/commit` idempotency, use the retry branch of Scenario 6 (after `crash_after_decision_log`) or test directly in `tests/test_rm_standalone.py`. / `drop_response` là cờ one-shot dùng chung cho mọi endpoint, nên nếu bật trước `/book` nó sẽ nổ ở `/prepare` thay vì `/commit`. Để chứng minh tính idempotent của `/commit`, dùng nhánh gửi lại của Scenario 6 (sau `crash_after_decision_log`) hoặc test trực tiếp trong `tests/test_rm_standalone.py`.

### 7.2 Coordinator (`:8000`)

| Method and path | Request | Success / Thành công |
|---|---|---|
| `POST /book` | `{"idempotency_token", "flight_id", "flight_qty", "hotel_id", "hotel_qty"}` | `200 {"tx_id", "status": "COMMITTED" \| "ABORTED" \| "IN_PROGRESS", "message"}` |
| `POST /begin_transaction` | same body as `/book` / cùng nội dung với `/book` | `200 {"tx_id", "status": "IN_PROGRESS", "message"}`; a repeated token returns the existing transaction / token lặp trả giao dịch cũ |
| `POST /end_transaction` | `{"tx_id"}` | `200 {"tx_id", "status", "message"}` after 2PC / sau khi chạy 2PC |
| `POST /abort_transaction` | `{"tx_id"}` | `200 {"tx_id", "status": "ABORTED", "message"}` |
| `GET /transactions/{tx_id}` | – | `200 {"tx_id", "status", "message"}`, read-only for clients / chỉ đọc, dành cho client |
| `GET /wal?limit=30` | – | `200 {"server": "COORD", "lines": [...]}` |
| `GET /transaction_status/{tx_id}` | – | `200 {"tx_id", "decision": "GLOBAL_COMMIT" \| "GLOBAL_ABORT" \| "WAITING"}` |
| `GET /health` | – | `200 {"status": "READY", "server": "COORD"}`. The Coordinator accepts no connections until startup recovery finishes, so the Supervisor just polls until this succeeds. **VI:** Coordinator không nhận kết nối cho đến khi recovery xong, nên Supervisor chỉ cần poll đến khi gọi thành công |
| `POST /chaos/config` | `{"crash_after_votes_collected": false, "crash_after_decision_log": false, "delay_ms": 0}` | `200 {"status": "UPDATED", "config": {...}}` |

Errors / Lỗi: `404` unknown `tx_id` on `/end_transaction`, `/abort_transaction`, `/transactions/{tx_id}`; `409` token reused with different booking data, or abort after `GLOBAL_COMMIT`; `422` invalid payload. / `404` khi `tx_id` lạ; `409` khi dùng lại token với dữ liệu khác hoặc abort sau `GLOBAL_COMMIT`; `422` khi dữ liệu sai.

A repeated `/book` with the same `idempotency_token` returns the stored outcome (`IN_PROGRESS` while the transaction is still running). The mapping `idempotency_token -> tx_id` is written in the same WAL record as `START_2PC`.
**VI:** `/book` lặp với cùng `idempotency_token` trả kết quả đã lưu (`IN_PROGRESS` nếu giao dịch còn đang chạy). Ánh xạ `idempotency_token -> tx_id` được ghi trong cùng record WAL với `START_2PC`.

**Transaction primitives / Các hàm nguyên thủy giao dịch (Fig. 1-8).** `tp_monitor.py` exposes `begin_transaction()`, `end_transaction()`, `abort_transaction()`; `/book` is built on them:

* `begin_transaction()` allocates `tx_id` and logs `START_2PC`. / cấp `tx_id` và ghi `START_2PC`.
* `end_transaction()` runs the 2PC: `VOTE_REQUEST`, collect votes, log the decision, multicast it. / chạy 2PC: gửi `VOTE_REQUEST`, thu phiếu, ghi quyết định, multicast.
* `abort_transaction()` logs `GLOBAL_ABORT` and multicasts it. / ghi `GLOBAL_ABORT` và multicast.

**Coordinator chaos flags / Cờ chaos của Coordinator** (one-shot, RAM only; `delay_ms` persists until reset):

| Flag | Crash point / Điểm sập | Expected outcome / Kết quả kỳ vọng |
|---|---|---|
| `crash_after_votes_collected` | In `WAIT`: all votes received, **before** any decision is logged / đã nhận đủ phiếu, **trước** khi ghi quyết định | RMs stay `READY` and blocked; on restart the Coordinator logs `GLOBAL_ABORT` and sends it |
| `crash_after_decision_log` | After the decision is `fsync`ed, **before** it is sent to RMs / sau khi `fsync` quyết định, **trước** khi gửi cho RM | RMs stay `READY` and blocked; on restart the Coordinator re-sends the logged decision |
| `delay_ms` | Sleep before processing until reset to `0` | Must stay below `coordinator_timeout` |

### 7.3 Supervisor (Student 3)

Decision: `client_chaos/supervisor.py` is a **Python module** with the functions `start(name)`, `kill(name)`, `restart(name)` and `wait_ready(name, timeout)`, imported directly by `demo_scenarios.py`. It manages `AIRLINE`, `HOTEL` and the Coordinator (for Scenario 6); `wait_ready` polls `GET /health` until it succeeds. `start` refuses to run when the port is already taken. For manual use, `python -m client_chaos.supervisor up` starts all three services until Ctrl+C (add `--fresh` to reset `storage/`); without arguments it walks through killing and restarting Hotel. **No separate HTTP server on `:9000` is built.**
**VI:** Chốt: `client_chaos/supervisor.py` là một **module Python** có các hàm `start(name)`, `kill(name)`, `restart(name)`, `wait_ready(name, timeout)` để `demo_scenarios.py` import gọi trực tiếp. Module quản lý `AIRLINE`, `HOTEL` và Coordinator (cho Scenario 6); `wait_ready` poll `GET /health` đến khi thành công. `start` báo lỗi nếu cổng đang bị chiếm. Khi chạy tay, `python -m client_chaos.supervisor up` bật cả ba service đến khi Ctrl+C (thêm `--fresh` để xóa `storage/`); không có tham số thì chạy từng bước giết và bật lại Hotel. **Không dựng thêm HTTP server ở cổng `:9000`.**

**Scope / Phạm vi:** the supervisor manages local processes, not containers. With Docker, use `docker compose kill <service>` and `docker compose start <service>` (section 5.1). / Supervisor quản lý tiến trình cục bộ, không quản lý container. Với Docker, dùng `docker compose kill <service>` và `docker compose start <service>` (mục 5.1).

---

## 8. Verification Scenarios / Các kịch bản kiểm thử

The table below lists the six team scenarios. `python -m client_chaos.demo_scenarios` covers them with **ten automated runs**; each starts from fresh seed data, prints its trace and ends with **automatic assertions** (expected inventory, no leftover locks, same outcome on both RMs). Pass run numbers to select some, for example `python -m client_chaos.demo_scenarios 7 8`.
**VI:** Bảng dưới là sáu kịch bản chung của nhóm. `python -m client_chaos.demo_scenarios` kiểm tra chúng bằng **mười lượt chạy tự động**; mỗi lượt bắt đầu từ dữ liệu seed, in trace và kết thúc bằng **assertion tự động** (tồn kho kỳ vọng, không còn khóa, hai RM cùng kết quả). Thêm số để chọn lượt chạy, ví dụ `python -m client_chaos.demo_scenarios 7 8`.

| # | Scenario / Kịch bản | What it proves / Chứng minh điều gì |
|---|---|---|
| 1 | **Happy path:** both RMs vote commit, `GLOBAL_COMMIT`, both persist and release locks | Atomic commit / Commit nguyên tử |
| 2 | **Business rollback:** Airline `VOTE_COMMIT`, Hotel (`SOLD_OUT_999`) `VOTE_ABORT`, `GLOBAL_ABORT`, Airline rolls back | Atomic abort / Abort nguyên tử |
| 3 | **Last seat:** two concurrent `/book` calls for `VJ456` with distinct tokens and sufficient rooms. The Coordinator serializes them. One commits and the other aborts for insufficient inventory. | Concurrency transparency / Hai yêu cầu cùng đặt vé cuối, chỉ một giao dịch thành công |
| 4 | **Participant crash in `READY`:** Hotel crashes (`crash_after_vote_reply`; also run `crash_after_vote_log`), Supervisor restarts it, Phase 1 restores the lock, Phase 2 resolves the outcome | Uncertain-state recovery / Phục hồi trạng thái không chắc chắn |
| 5 | **Crash after `GLOBAL_COMMIT` log:** Hotel crashes (`crash_after_commit_log`); restart detects `lsn > applied_lsn` and replays | LSN REDO, idempotent recovery / REDO theo LSN |
| 6 | **Coordinator crash and 2PC blocking (Sec. 8.5):** triggered with `crash_after_decision_log` (run again with `crash_after_votes_collected` for the abort branch); RMs keep locks and reject conflicting bookings until the Coordinator restarts, recovers from `coord_wal.log` and re-broadcasts the decision | Blocking nature of 2PC / Bản chất chặn của 2PC |
| ★ | **Retry / idempotency** (inside 1 and 6): same `idempotency_token`, or a re-sent `/commit`, never double-deducts | Idempotency / Tính idempotent |

**Automated runs in `demo_scenarios.py` / Các lượt chạy tự động:**

| Run / Lượt | Injected fault / Lỗi được chèn | Expected result / Kết quả | Scenario above / Kịch bản ở trên |
|---|---|---|---|
| 1 | None; same token sent again / Không có; gửi lại cùng token | `COMMITTED`, deducted once / trừ một lần | 1, ★ |
| 2 | `SOLD_OUT_999` | `ABORTED`, Airline rolls back / hoàn tác | 2 |
| 3 | Five clients, one seat / Năm khách, một ghế | 1 `COMMITTED`, 4 `ABORTED` | 3 |
| 4 | Hotel `crash_before_vote` (`INIT`) | `ABORTED` | – |
| 5 | Hotel `crash_after_vote_log` (`READY`) | `ABORTED`, lock recovered then released / khôi phục rồi nhả khóa | 4 |
| 6 | Hotel `crash_after_commit_log` | `COMMITTED`, REDO once / một lần | 5 |
| 7 | Coordinator `crash_after_votes_collected` | RMs block, then `ABORTED` / RM bị chặn rồi abort | 6, ★ |
| 8 | Coordinator `crash_after_decision_log` | RMs block, then `COMMITTED` / RM bị chặn rồi commit | 6, ★ |
| 9 | Coordinator `delay_ms`, client times out / client quá hạn | Same token: 1 booking; new token per retry: several / Cùng token: 1 vé; đổi token: nhiều vé | ★ |
| 10 | Hotel `delay_ms` above `COORDINATOR_TIMEOUT` / lớn hơn hạn chờ | `ABORTED`, late vote has no effect / phiếu trễ vô hiệu | – |

`crash_after_vote_reply` is not part of the automated runs: Hotel exits about 50 ms after replying, so the commit may already be finished. Arm it by hand with `python -m client_chaos.chaos_injector HOTEL crash_after_vote_reply`. / `crash_after_vote_reply` không nằm trong các lượt tự động: Hotel tắt khoảng 50 ms sau khi trả phiếu nên commit có thể đã xong. Bật tay bằng lệnh trên.

### Expected trace format / Định dạng trace mẫu (Lecture 05)

```text
[COORD] Tx 101 Started -> Log START_2PC
[COORD] Multicast VOTE_REQUEST
[AIRLINE] Log VOTE_COMMIT -> Reply VOTE_COMMIT
[HOTEL] Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT
[COORD] Recv VOTE_ABORT -> Log GLOBAL_ABORT
[COORD] Multicast GLOBAL_ABORT
[AIRLINE] Recv GLOBAL_ABORT -> Rollback -> Reply ACK
[SYSTEM] Tx 101 Aborted Cleanly.
```

Log prefixes are fixed: `[COORD]`, `[AIRLINE]`, `[HOTEL]`, `[SYSTEM]`. The Coordinator appends the `tx_id` in parentheses, so interleaved transactions can be told apart. `[SYSTEM]` is printed after both ACKs. / Tiền tố log cố định như trên. Coordinator thêm `tx_id` trong ngoặc để phân biệt các giao dịch xen kẽ. Dòng `[SYSTEM]` in sau khi đủ hai ACK.

### 8.1 Dashboard demo / Demo các kịch bản bằng Dashboard

`client_chaos/dashboard/index.html` is one optional three-tab file. The **Student 2 · Resource Managers** tab is implemented in this scope: it independently polls the two RMs and displays health, inventory, lock owners, tentative writes, chaos flags and a merged RM WAL trace. An unavailable RM affects only its own panel; the tab does not call the Coordinator. The **Student 1 · Coordinator** tab reads the live Coordinator WAL through `GET /wal`. The Client/Chaos tab is an integration placeholder and sends no requests.
**VI:** `client_chaos/dashboard/index.html` là một file tùy chọn có ba tab. Trong phạm vi này, tab **Student 2 · Resource Managers** đã hoạt động: poll độc lập hai RM và hiển thị health, tồn kho, chủ khóa, ghi tạm, cờ chaos và WAL gộp. Một RM bị lỗi chỉ ảnh hưởng panel của chính nó; tab không gọi Coordinator. Tab **Student 1 · Coordinator** đọc WAL thật của Coordinator qua `GET /wal`. Tab Client/Chaos là khung chờ tích hợp, hiện không gửi request.

**How to open / Cách mở:** open the file directly in a browser. Configure the Airline and Hotel URLs in the form if needed. The implemented tab uses `GET /health`, `GET /state`, `GET /wal`, and `POST /chaos/config`.

**Requirements / Yêu cầu:**

* The implemented Student 2 tab requires CORS only on both RMs; the RM servers already allow `GET` and `POST` from the dashboard. The Coordinator allows CORS from local pages for the Student 1 tab. / Tab Student 2 chỉ cần CORS trên hai RM; RM đã cho phép `GET` và `POST` từ dashboard. Coordinator cho phép CORS từ trang cục bộ để phục vụ tab Student 1.
* Locks last only milliseconds in a fast run. Before Scenarios 1–3, Student 3 sets `delay_ms` (for example `1500`, always **below** `coordinator_timeout`) on the RMs via `chaos_injector.py`, so locks and tentative writes stay visible for a few polls. / Khóa chỉ tồn tại vài mili-giây khi chạy nhanh. Trước Scenario 1–3, Student 3 đặt `delay_ms` (ví dụ `1500`, luôn **nhỏ hơn** `coordinator_timeout`) cho các RM qua `chaos_injector.py` để khóa và ghi tạm còn hiện được vài nhịp poll.
* The chaos buttons on each RM panel arm **one-shot** flags (`crash_before_vote`, `crash_after_vote_log`, `crash_after_vote_reply`, `crash_after_commit_log`, `drop_response`) and ask for confirmation; "reset all" clears them. Coordinator flags (`crash_after_votes_collected`, `crash_after_decision_log`) are armed with `chaos_injector.py`. Killing and restarting a process is done with the Supervisor (or `docker compose kill/start`), not from the browser. / Các nút chaos trên panel RM bật cờ **one-shot** và hỏi xác nhận; "reset all" xóa cờ. Cờ của Coordinator bật bằng `chaos_injector.py`. Kill và restart tiến trình dùng Supervisor (hoặc `docker compose kill/start`), không làm từ trình duyệt.

**RM evidence in the scenarios / Bằng chứng RM trong các kịch bản:**

| # | Who drives / Ai điều khiển | What to look at on the dashboard / Cần nhìn gì | Expected result / Kết quả kỳ vọng |
|---|---|---|---|
| 1 | Student 3 (client `/book`) | Both panels: `VN123` and `REX_101` become **locked by Tx_x** with a tentative write; the merged trace shows two `VOTE_COMMIT`, then two `GLOBAL_COMMIT` | Locks and tentative writes disappear; each `available` drops by 1 |
| 2 | Student 3 | Airline shows lock + tentative; Hotel row `SOLD_OUT_999` gets a `VOTE_ABORT` line with no lock; then Airline gets `GLOBAL_ABORT` | Airline lock released; `available` unchanged on both |
| 3 | Student 3 (two concurrent `/book`) | After the first commit, Airline votes `VOTE_ABORT` (`Insufficient inventory`) for the second booking | `VJ456` ends at 0. To observe `Lock Conflict`, send overlapping `/prepare` requests directly to Airline. |
| 4 | Student 3 arms the Hotel flag `crash_after_vote_reply`, Student 2 narrates | Hotel badge turns **OFFLINE**; after restart it is briefly `RECOVERING`, then `READY`; `REX_101` is still **locked by Tx_x** with its tentative write (rebuilt from the WAL) | After the Coordinator's decision the lock disappears; `available` drops by 1 on commit, unchanged on abort. Also run `crash_after_vote_log`: the Coordinator aborts, and the recovered lock is released with `GLOBAL_ABORT` |
| 5 | Student 3 arms Hotel `crash_after_commit_log`, Student 2 narrates | Hotel goes **OFFLINE**; its last trace line is already `GLOBAL_COMMIT`, but `available` is not yet reduced; after restart `available` drops by exactly 1 | LSN REDO applied once; a re-sent `/commit` leaves the value unchanged |
| 6 | Student 3 arms the Coordinator flag and kills it, Student 1 narrates | Coordinator tab cannot read the WAL while the process is down; RM panels still show both locks. After restart the tab shows the recovered WAL | `crash_after_decision_log`: both RMs commit. `crash_after_votes_collected`: both abort. The WAL ends with `TX_COMPLETE` and the locks disappear |
| ★ | Student 3 | Trace shows only one `GLOBAL_COMMIT` per `tx_id` after a retry | `available` is deducted once |

**Suggested roles for a full-team demo / Phân vai gợi ý khi demo nhóm:** Student 3 drives (`demo_scenarios.py` or the client); Student 1 explains the `[COORD]` log; Student 2 explains the RM tab, locks, WAL and recovery. Tab 1 displays the Coordinator WAL. / Student 3 điều khiển (`demo_scenarios.py` hoặc client); Student 1 giải thích log `[COORD]`; Student 2 trình bày tab RM, khóa, WAL và phục hồi. Các tab còn lại cần chủ module tích hợp trước khi hiển thị dữ liệu.

### 8.2 Independent demo per student / Demo độc lập của từng thành viên

Grading is per student. Because the modules only talk through the frozen HTTP contract (section 7), **each student can demo alone**; the other modules are replaced by simple stand-ins. The role table in 8.1 describes the full team demo, not a requirement.
**VI:** Điểm chấm riêng từng người. Vì các module chỉ giao tiếp qua hợp đồng HTTP đã chốt (mục 7), **mỗi thành viên tự demo được một mình**; module của người khác được thay bằng bản giả đơn giản. Bảng phân vai ở 8.1 là demo cả nhóm, không phải điều kiện bắt buộc.

| Student | Runs alone / Chạy một mình | Stand-ins for the others / Thay thế người khác |
|---|---|---|
| 2 – Resource Managers | `AIRLINE` + `HOTEL` only | Coordinator: `rm_tools/mock_coord.py` and `rm_tools/rm_demo.py` (or simulated RPC controls in Tab 2 via `rm_tools/rm_workbench.py`, or `curl`). Chaos: `POST /chaos/config` or the Student 2 tab in `client_chaos/dashboard/index.html`. Supervisor: `rm_demo.py`, `rm_workbench.py`, `kill -9`, or `docker compose kill/start` |
| 1 – Coordinator | Coordinator only | Mock RMs (`tests/test_coord_mock.py`) |
| 3 – Client / Chaos | Client, chaos injector, supervisor | Mock Coordinator and mock RMs |

**Student 2 solo demo (about 10 minutes) / Demo một mình của Student 2:** state at the start that the Coordinator is *simulated* (by `rm_demo.py`, `mock_coord.py` or `curl`); that is legitimate because the RM only reacts to `/prepare`, `/commit`, `/abort` and `GET /transaction_status`.

1. **Vote and lock:** send `/prepare` (VN123); show lock + tentative write (dashboard or `GET /state`) and the `VOTE_COMMIT` line in the WAL, available still unchanged.
2. **Commit and abort follow the decision:** `/commit` → available −1, lock gone, `applied_lsn` advanced; `SOLD_OUT_999` → `VOTE_ABORT`; `/prepare` then `/abort` → tentative write discarded.
3. **Lock conflict and ownership (Scenario 3):** second `/prepare` on `VJ456` → `Lock Conflict`; its `/abort` keeps the first transaction's lock.
4. **Crash in `READY` (Scenario 4):** arm `crash_after_vote_reply` (then `crash_after_vote_log`) on Hotel via `POST /chaos/config`, send `/prepare`, restart Hotel; show Phase 1 restoring lock and tentative write, mock Coordinator answering `WAITING` (lock held), then `GLOBAL_COMMIT` / `GLOBAL_ABORT` (resolved).
5. **REDO (Scenario 5):** arm `crash_after_commit_log`, send `/commit`, restart; show `GLOBAL_COMMIT` already in the WAL but the DB unchanged before restart, `available` reduced exactly once after, and a repeated `/commit` changing nothing.
6. **Extras:** idempotency and `409` cases, torn WAL tail, and the concurrency stress test.

Everything above is scripted in `python -m rm_tools.rm_demo`, or runnable 100% by buttons on the dashboard via `python -m rm_tools.rm_workbench`; the manual steps are in `docs/demo_guide_student2.md`. / Toàn bộ nằm trong `python -m rm_tools.rm_demo` hoặc thao tác 100% trên Dashboard qua `python -m rm_tools.rm_workbench`; các bước làm tay ở `docs/demo_guide_student2.md`.

**Dashboard** · Tab 1 reads the live Coordinator WAL. Tab 2 retains the standalone RM workbench. Tab 3 is reserved for Student 3. / Tab 1 xem WAL thật, tab 2 giữ công cụ demo RM độc lập, tab 3 dành cho Student 3.

---

## 9. Testing / Kiểm thử

```bash
python -m pytest tests/
```

* `tests/test_rm_standalone.py` – mock Coordinator to test one RM alone: state machine, lock ownership, idempotency, torn WAL tail, LSN REDO, two-phase recovery. / Dùng Coordinator giả để kiểm thử riêng một RM.
* `tests/test_coord_mock.py` – mock RMs to test the Coordinator alone: decisions, timeouts, retries, idempotent `/book`, recovery, `tx_id` uniqueness after restart. / Dùng RM giả để kiểm thử riêng Coordinator.

---

## 10. Deliverables / Sản phẩm nộp

1. Executable source code (Python). / Mã nguồn chạy được.
2. Console trace log of 2PC message sequences and conflict/recovery traces (`docs/sample_trace_output.txt`). / Log trace console.
3. 2-page architectural design report (`docs/design_report_2pages.pdf`). / Báo cáo thiết kế 2 trang.

---

## 11. Troubleshooting / Xử lý sự cố

| Symptom / Triệu chứng | Likely cause / Nguyên nhân có thể |
|---|---|
| `503` from an RM | Still in recovery Phase 1: wait for `/health = READY` / Đang ở pha 1: chờ `/health = READY` |
| RM holds a lock after restart / RM giữ khóa sau khi restart | Tx was `READY` and the Coordinator has not decided (`WAITING`); expected / Đúng thiết kế |
| Booking aborts with `Lock Conflict` | Another tx holds the resource, including one stuck in `READY` / Có giao dịch khác giữ tài nguyên, kể cả giao dịch kẹt ở `READY` |
| Unexpected aborts when delay is injected | `delay_ms` is not below `coordinator_timeout` |
| RM crashes again after restart / RM sập lại sau khi restart | Chaos flags must not persist; keep them in RAM only / Cờ chaos không được lưu bền |
| Port already in use / Cổng đang bị chiếm | Another process holds the port: stop it with Ctrl+C or end it by PID / Tiến trình khác đang giữ cổng: nhấn Ctrl+C hoặc tắt theo PID |
| Coordinator reuses `Tx_101` after restart | Counter not restored from `coord_wal.log` (see 6.4) / Bộ đếm chưa khôi phục từ WAL |
| Docker: host can reach `localhost:8001` but services cannot reach each other | A URL still says `localhost`; inside Docker use `http://airline:8001`, `http://hotel:8002`, `http://coordinator:8000` / URL vẫn là `localhost`; trong Docker phải dùng tên service |
| Docker: "connection refused" from the host even though the container runs | Server bound to `127.0.0.1`; set `BIND_HOST=0.0.0.0` / Server chỉ lắng nghe `127.0.0.1`; đặt `BIND_HOST=0.0.0.0` |
| Docker: crashed container comes back by itself | `restart:` policy is not `"no"`, so Scenario 6 cannot show the blocked state / Chính sách `restart:` không phải `"no"` |
| Docker: `docker compose ps` never shows `healthy` | Service is stuck in recovery (`RECOVERING`) or crashed; read `docker compose logs <service>` / Service đang kẹt ở phục hồi hoặc đã sập; xem log |
| Docker: data survives after `docker compose down` | Expected: volumes persist; use `down -v` for a full reset / Đúng thiết kế; dùng `down -v` để xóa sạch |
| Dashboard: every badge shows `OFFLINE` although services run | CORS not enabled on the RMs / Coordinator, or wrong URL in the header (see 8.1) / Chưa bật CORS hoặc sai URL ở đầu trang |
| Dashboard: locks never visible | Scenarios run too fast; set `delay_ms` (below `coordinator_timeout`) before the run / Kịch bản chạy quá nhanh; đặt `delay_ms` trước khi chạy |

To reset all state, stop all processes and delete `storage/`, then restart (data is reloaded from `common/seed_data.json`).
**VI:** Để đặt lại toàn bộ trạng thái, dừng mọi tiến trình, xóa thư mục `storage/` rồi khởi động lại (dữ liệu được nạp lại từ `common/seed_data.json`).

With Docker, run `docker compose down -v` instead. / Với Docker, chạy `docker compose down -v`.