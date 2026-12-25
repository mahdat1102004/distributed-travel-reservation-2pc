"""Demo + kiểm thử tự động các kịch bản lỗi (Student 3).

Bám theo slide 32-33 Lect05 (Crash Recovery Decision Tree, 2PC blocking) và
slide 53-54 (Failure Injection & Log Recovery Test). Mỗi kịch bản:
  1) dựng lại hệ thống từ dữ liệu seed, 2) chạy booking + chèn lỗi,
  3) chờ hệ thống ổn định, 4) tự kiểm tra các bất biến -> PASS / FAIL.

Chạy tất cả:   python -m client_chaos.demo_scenarios
Chạy một số:   python -m client_chaos.demo_scenarios 4 6
"""
import json, sys, threading, time
from pathlib import Path

import requests

from common import config
from client_chaos import supervisor as sup
from client_chaos import chaos_injector as chaos
from client_chaos.rpc_client import book_trip, run_concurrent, summary

SEED = json.loads((sup.ROOT / "common" / "seed_data.json").read_text(encoding="utf-8"))
RMS = ("AIRLINE", "HOTEL")


# ----------------------------------------------------------------- tiện ích
def say(msg):
    print(f"[SYSTEM] {msg}", flush=True)


def rm_state(name):
    return requests.get(sup._url(name) + "/state", timeout=3).json()


def available(name, rid):
    return rm_state(name)["resources"][rid]["available"]


def wait_quiet(timeout=20.0):
    """Chờ tới khi không RM nào còn giữ khoá hay giao dịch READY (mọi tx đã có quyết định)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        states = [rm_state(n) for n in RMS]
        busy = any(s["locks"] or s["tentative"] or
                   any(h["state"] == "READY" for h in s["tx_history"].values()) for s in states)
        if not busy:
            return
        time.sleep(0.3)
    raise AssertionError("Hệ thống không ổn định: vẫn còn khoá / giao dịch READY")


def check_invariants():
    """Ba bất biến an toàn. Trả về danh sách lỗi (rỗng = đúng)."""
    errors = []
    states = {n: rm_state(n) for n in RMS}
    # (a) Không còn khoá / ghi tạm
    for n, s in states.items():
        if s["locks"] or s["tentative"]:
            errors.append(f"{n} còn khoá {s['locks']} / ghi tạm {list(s['tentative'])}")
    # (b) Tồn kho = seed - tổng số lượng của các tx COMMITTED (không trừ thiếu, không trừ 2 lần)
    for n, s in states.items():
        for rid, res in s["resources"].items():
            committed = sum(h["quantity"] or 0 for h in s["tx_history"].values()
                            if h["state"] == "COMMITTED" and h["resource_id"] == rid)
            expect = SEED[n][rid]["available"] - committed
            if res["available"] != expect:
                errors.append(f"{n}.{rid}: available={res['available']} nhưng phải là {expect}")
    # (c) Nguyên tử: tx nào COMMITTED ở RM này thì cũng COMMITTED ở RM kia
    a, h = states["AIRLINE"]["tx_history"], states["HOTEL"]["tx_history"]
    for tx in set(a) | set(h):
        sa = a.get(tx, {}).get("state")
        sh = h.get(tx, {}).get("state")
        if (sa == "COMMITTED") != (sh == "COMMITTED"):
            errors.append(f"VI PHẠM NGUYÊN TỬ {tx}: AIRLINE={sa}, HOTEL={sh}")
    return errors


def committed_count(rid="VN123", rm="AIRLINE"):
    return sum(1 for x in rm_state(rm)["tx_history"].values()
               if x["state"] == "COMMITTED" and x["resource_id"] == rid)


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)
    say(f"  OK: {msg}")


def in_background(fn, *args, **kw):
    """Chạy một booking ở thread nền (để vừa chờ client, vừa kill/restart server)."""
    box = {}
    t = threading.Thread(target=lambda: box.setdefault("r", fn(*args, **kw)), daemon=True)
    t.start()
    return t, box


# ------------------------------------------------------------------ kịch bản
def s1_happy_path():
    """Cả hai RM VOTE_COMMIT -> GLOBAL_COMMIT. Gửi lại cùng token không trừ thêm."""
    r = book_trip("VN123", "REX_101")
    expect(r["status"] == "COMMITTED", "booking COMMITTED")
    again = book_trip("VN123", "REX_101", token=r["token"])
    expect(again["tx_id"] == r["tx_id"], "gửi lại cùng token -> trả lại đúng tx cũ")
    wait_quiet()
    expect(available("AIRLINE", "VN123") == 9 and available("HOTEL", "REX_101") == 4,
           "VN123=9, REX_101=4 (chỉ trừ 1 lần)")


def s2_vote_abort():
    """Slide 53: participant bỏ phiếu ABORT (phòng hết chỗ) -> GLOBAL_ABORT, Airline rollback."""
    r = book_trip("VN123", "SOLD_OUT_999")
    expect(r["status"] == "ABORTED", "booking ABORTED vì HOTEL VOTE_ABORT")
    wait_quiet()
    expect(available("AIRLINE", "VN123") == 10, "AIRLINE rollback, VN123 vẫn 10")


def s3_concurrent():
    """5 khách cùng tranh 1 ghế cuối VJ456 -> đúng 1 COMMITTED."""
    c = summary(run_concurrent(5, "VJ456", "REX_101"))
    expect(c["COMMITTED"] == 1 and c["ABORTED"] == 4, "đúng 1 COMMITTED, 4 ABORTED")
    wait_quiet()
    expect(available("AIRLINE", "VJ456") == 0 and available("HOTEL", "REX_101") == 4,
           "VJ456=0, REX_101 chỉ giảm 1")


def s4_participant_crash_init():
    """Slide 32: participant crash ở INIT (trước khi ghi phiếu) -> coordinator abort."""
    chaos.arm("HOTEL", crash_before_vote=True)
    r = book_trip("VN123", "REX_101")
    sup.wait_crashed("HOTEL")
    expect(r["status"] == "ABORTED", "coordinator không nhận được phiếu -> GLOBAL_ABORT")
    sup.start("HOTEL"); sup.wait_ready("HOTEL")
    wait_quiet()
    expect(available("AIRLINE", "VN123") == 10, "AIRLINE rollback")


def s5_participant_crash_ready():
    """Slide 32: participant crash ở READY (đã ghi VOTE_COMMIT) -> khởi động lại phải hỏi coordinator."""
    chaos.arm("HOTEL", crash_after_vote_log=True)
    r = book_trip("VN123", "REX_101")
    sup.wait_crashed("HOTEL")
    expect(r["status"] == "ABORTED", "coordinator mất phiếu của HOTEL -> GLOBAL_ABORT")
    sup.start("HOTEL"); sup.wait_ready("HOTEL")
    locks = rm_state("HOTEL")["locks"]
    say(f"  HOTEL vừa khởi động lại, khoá đọc từ WAL: {locks}")
    wait_quiet()   # HOTEL hỏi GET /transaction_status -> GLOBAL_ABORT -> nhả khoá
    expect(available("HOTEL", "REX_101") == 5, "HOTEL hỏi coordinator, abort, nhả khoá")


def s6_participant_redo():
    """Participant crash sau khi ghi GLOBAL_COMMIT nhưng chưa sửa DB -> REDO theo WAL."""
    chaos.arm("HOTEL", crash_after_commit_log=True)
    r = book_trip("VN123", "REX_101")
    sup.wait_crashed("HOTEL")
    expect(r["status"] == "COMMITTED", "quyết định là GLOBAL_COMMIT")
    sup.start("HOTEL"); sup.wait_ready("HOTEL")
    wait_quiet()
    expect(available("HOTEL", "REX_101") == 4, "HOTEL REDO đúng 1 lần: REX_101=4")


def s7_coordinator_crash_wait():
    """Slide 32: coordinator crash ở WAIT (đủ phiếu, chưa ghi quyết định) -> recovery GLOBAL_ABORT."""
    chaos.arm("COORD", crash_after_votes_collected=True)
    t, box = in_background(book_trip, "VN123", "REX_101", timeout=2.0, max_retries=15)
    sup.wait_crashed("COORD")
    time.sleep(2)
    s = rm_state("AIRLINE")
    say(f"  Coordinator chết. AIRLINE đang BLOCK, giữ khoá: {s['locks']}")
    expect(bool(s["locks"]), "participant READY bị chặn (2PC blocking, slide 33)")
    sup.start("COORD"); sup.wait_ready("COORD")
    t.join(30)
    expect(box["r"]["status"] == "ABORTED", "client retry cùng token -> nhận ABORTED (không có tx mới)")
    expect(len(box["r"]["tx_ids"]) == 1, "chỉ có 1 tx_id dù client gửi nhiều lần")
    wait_quiet()
    expect(available("AIRLINE", "VN123") == 10, "cả hai RM abort, nhả khoá")


def s8_coordinator_crash_commit():
    """Slide 32: coordinator crash sau khi ghi GLOBAL_COMMIT -> recovery gửi lại GLOBAL_COMMIT."""
    chaos.arm("COORD", crash_after_decision_log=True)
    t, box = in_background(book_trip, "VN123", "REX_101", timeout=2.0, max_retries=15)
    sup.wait_crashed("COORD")
    time.sleep(2)
    expect(bool(rm_state("HOTEL")["locks"]), "HOTEL READY, giữ khoá, chờ quyết định")
    sup.start("COORD"); sup.wait_ready("COORD")
    t.join(30)
    expect(box["r"]["status"] == "COMMITTED", "client retry cùng token -> COMMITTED")
    wait_quiet()
    expect(available("AIRLINE", "VN123") == 9 and available("HOTEL", "REX_101") == 4,
           "commit đúng 1 lần ở cả hai RM")


def s9_idempotency_timeout():
    """Mạng chậm: client timeout và retry. Cùng token -> trừ 1 lần. Token mới (naive) -> trừ nhiều lần."""
    chaos.delay("COORD", 1500)                       # coordinator trả lời sau 1.5s
    r = book_trip("VN123", "REX_101", timeout=0.5)   # client chỉ chờ 0.5s
    wait_quiet()
    expect(r["status"] == "COMMITTED" and r["attempts"] > 1, f"đúng cách: {r['attempts']} lần gửi, 1 booking")
    expect(committed_count() == 1, "VN123 chỉ bị trừ 1 lần")
    bad = book_trip("VN123", "REX_101", timeout=0.5, naive=True)
    chaos.delay("COORD", 0)
    time.sleep(2.5)                                  # chờ các request "ma" xử lý xong
    wait_quiet()
    n = committed_count() - 1
    say(f"  NAIVE: client gửi {bad['attempts']} lần với token mới -> {n} booking bị trừ tiền!")
    expect(n > 1, "naive tạo double-charging -> chứng minh vì sao cần idempotency token")


def s10_participant_slow_vote():
    """HOTEL sống nhưng trả phiếu trễ hơn hạn chờ của coordinator -> GLOBAL_ABORT, phiếu trễ vô hiệu."""
    limit = config.COORDINATOR_TIMEOUT               # hạn chờ phiếu, mặc định 5s
    chaos.delay("HOTEL", int(limit * 1000) + 1000)   # HOTEL trả lời muộn hơn hạn 1s
    start = time.monotonic()
    r = book_trip("VN123", "REX_101", timeout=limit + 3)
    took = time.monotonic() - start
    chaos.delay("HOTEL", 0)
    expect(r["status"] == "ABORTED" and "timeout" in r["message"].lower() and took >= limit,
           f"coordinator chờ {took:.1f}s, quá hạn {limit:g}s -> GLOBAL_ABORT")
    deadline = time.monotonic() + 10
    while r["tx_id"] not in rm_state("HOTEL")["tx_history"]:   # chờ HOTEL xử lý xong request trễ
        if time.monotonic() > deadline:
            raise AssertionError("HOTEL không xử lý request trễ")
        time.sleep(0.2)
    wait_quiet()
    expect(rm_state("HOTEL")["tx_history"][r["tx_id"]]["state"] == "ABORTED",
           "phiếu trễ của HOTEL không đổi được quyết định, HOTEL cũng abort")
    expect(available("AIRLINE", "VN123") == 10 and available("HOTEL", "REX_101") == 5,
           "cả hai RM rollback: VN123=10, REX_101=5")


SCENARIOS = {
    1: ("Happy path + gửi lại cùng token", s1_happy_path),
    2: ("Participant VOTE_ABORT -> GLOBAL_ABORT", s2_vote_abort),
    3: ("5 khách tranh 1 ghế cuối (đồng thời)", s3_concurrent),
    4: ("Participant crash ở INIT", s4_participant_crash_init),
    5: ("Participant crash ở READY + recovery", s5_participant_crash_ready),
    6: ("Participant crash sau GLOBAL_COMMIT log (REDO)", s6_participant_redo),
    7: ("Coordinator crash ở WAIT (blocking) + recovery", s7_coordinator_crash_wait),
    8: ("Coordinator crash sau GLOBAL_COMMIT log + recovery", s8_coordinator_crash_commit),
    9: ("Timeout + retry: idempotency vs naive", s9_idempotency_timeout),
    10: ("Participant trả phiếu quá hạn (vote timeout)", s10_participant_slow_vote),
}


def run(numbers):
    results = {}
    try:
        for i in numbers:
            title, fn = SCENARIOS[i]
            print(f"\n{'=' * 70}\n[SYSTEM] KỊCH BẢN {i}: {title}\n{'=' * 70}", flush=True)
            sup.start_all(fresh=True)               # mỗi kịch bản bắt đầu từ dữ liệu seed
            try:
                fn()
                errs = check_invariants()
                if errs:
                    raise AssertionError("; ".join(errs))
                say("  OK: bất biến (không khoá sót, tồn kho đúng, nguyên tử)")
                results[i] = "PASS"
            except Exception as e:
                say(f"  FAIL: {e}")
                results[i] = "FAIL"
    finally:
        sup.stop_all()
    print(f"\n{'=' * 70}")
    for i, res in results.items():
        print(f"[SYSTEM] {res}  {i}. {SCENARIOS[i][0]}")
    return all(v == "PASS" for v in results.values())


if __name__ == "__main__":
    nums = [int(x) for x in sys.argv[1:]] or list(SCENARIOS)
    sys.exit(0 if run(nums) else 1)
