"""Transactional RPC Client (Student 3).

Gửi yêu cầu đặt chuyến đi (1 vé máy bay + 1 phòng) tới TP Monitor qua POST /book.
- Mỗi ý định đặt vé có MỘT idempotency token (UUID). Retry luôn dùng lại token đó,
  nên coordinator nhận ra bản gửi lại và không đặt thêm (Sec 8.3.2, "Lost Reply Messages").
- Có thể gửi nhiều booking cùng lúc (run_concurrent) để thử tranh chấp.
- naive=True: cố tình tạo token MỚI mỗi lần retry, để chứng minh lỗi double-charging.

Chạy:  python -m client_chaos.rpc_client --n 5 --flight VJ456 --hotel REX_101
"""
import argparse, threading, time, uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

COORD_URL = "http://127.0.0.1:8000"
FINAL = ("COMMITTED", "ABORTED")
_print_lock = threading.Lock()


def log(msg):
    with _print_lock:                      # nhiều thread cùng in -> khoá để dòng không bị trộn
        print(f"[CLIENT] {msg}", flush=True)


def book_trip(flight_id, hotel_id, flight_qty=1, hotel_qty=1, token=None,
              timeout=3.0, max_retries=6, naive=False, label=""):
    """Đặt một chuyến đi. Trả về dict: token, tx_id, status, attempts, tx_ids (mọi tx đã thấy)."""
    token = token or str(uuid.uuid4())     # (1) tạo token MỘT lần, trước vòng lặp
    seen_tx = []
    wait = timeout                         # thời gian chờ reply, tăng gấp đôi sau mỗi lần timeout
    for attempt in range(1, max_retries + 1):
        if naive and attempt > 1:
            token = str(uuid.uuid4())      # SAI cố ý: mỗi lần retry là một booking mới
        body = {"idempotency_token": token,
                "flight_id": flight_id, "flight_qty": flight_qty,
                "hotel_id": hotel_id, "hotel_qty": hotel_qty}
        try:
            r = requests.post(COORD_URL + "/book", json=body, timeout=wait)    # (2) lời gọi RPC
        except (requests.Timeout, requests.ConnectionError) as exc:               # (3) không biết kết quả
            kind = "timeout" if isinstance(exc, requests.Timeout) else "mất kết nối"
            log(f"{label}{kind} lần {attempt} -> retry với "
                f"{'token MỚI (naive!)' if naive else 'CÙNG token'} {token[:8]}")
            time.sleep(min(0.3 * attempt, 2.0))                                   # backoff tăng dần
            wait = min(wait * 2, 10.0)                                            # cho server thêm thời gian
            continue
        if r.status_code == 409:                                                  # (4) token bị dùng sai
            raise ValueError(f"Token {token[:8]} đã dùng cho booking khác: {r.text}")
        if 400 <= r.status_code < 500:                                            # yêu cầu sai -> gửi lại vô ích
            raise ValueError(f"Yêu cầu không hợp lệ (HTTP {r.status_code}): {r.text[:200]}")
        if r.status_code != 200:
            log(f"{label}HTTP {r.status_code} lần {attempt}: {r.text[:120]}")
            time.sleep(min(0.3 * attempt, 2.0))
            continue
        data = r.json()
        if data["tx_id"] not in seen_tx:
            seen_tx.append(data["tx_id"])
        if data["status"] in FINAL:                                               # (5) có kết quả cuối
            log(f"{label}{data['status']} {data['tx_id'][:11]} sau {attempt} lần gửi "
                f"(token {token[:8]}): {data.get('message')}")
            return dict(token=token, tx_id=data["tx_id"], status=data["status"],
                        attempts=attempt, tx_ids=seen_tx, message=data.get("message"))
        log(f"{label}IN_PROGRESS {data['tx_id'][:11]} -> hỏi lại sau")              # (6) đang chạy 2PC
        time.sleep(min(0.3 * attempt, 2.0))
    log(f"{label}hết {max_retries} lần thử, KHÔNG BIẾT kết quả (token {token[:8]})")
    return dict(token=token, tx_id=seen_tx[-1] if seen_tx else None, status="UNKNOWN",
                attempts=max_retries, tx_ids=seen_tx, message=None)


def run_concurrent(n, flight_id, hotel_id, **kw):
    """n khách khác nhau (n token khác nhau) đặt CÙNG LÚC. Trả về list kết quả."""
    barrier = threading.Barrier(n)          # cho tất cả thread xuất phát cùng một thời điểm

    def one(i):
        barrier.wait()
        return book_trip(flight_id, hotel_id, label=f"khách {i}: ", **kw)

    with ThreadPoolExecutor(max_workers=n) as pool:
        return list(pool.map(one, range(1, n + 1)))


def summary(results):
    c = Counter(r["status"] for r in results)
    log("TỔNG KẾT: " + ", ".join(f"{k}={v}" for k, v in sorted(c.items())))
    return c


def main():
    ap = argparse.ArgumentParser(description="Transactional RPC client")
    ap.add_argument("--n", type=int, default=1, help="số khách đặt cùng lúc")
    ap.add_argument("--flight", default="VN123")
    ap.add_argument("--hotel", default="REX_101")
    ap.add_argument("--timeout", type=float, default=3.0)
    ap.add_argument("--token", help="dùng lại một token cụ thể (chỉ khi --n 1)")
    ap.add_argument("--naive", action="store_true", help="retry với token mới (để thấy double-charge)")
    a = ap.parse_args()
    if a.n == 1:
        summary([book_trip(a.flight, a.hotel, token=a.token, timeout=a.timeout, naive=a.naive)])
    else:
        summary(run_concurrent(a.n, a.flight, a.hotel, timeout=a.timeout, naive=a.naive))


if __name__ == "__main__":
    main()
