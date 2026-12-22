"""Chaos Injector (Student 3): bật lỗi có chủ đích vào Coordinator và 2 RM qua POST /chaos/config.

Cờ của RM (one-shot, tự tắt sau khi nổ, trừ delay_ms):
  crash_before_vote       chết trước khi ghi gì          -> participant crash ở INIT
  crash_after_vote_log    chết sau khi ghi VOTE_COMMIT   -> participant crash ở READY
  crash_after_vote_reply  chết ngay sau khi trả phiếu    -> crash ở READY, coordinator có thể đã nhận phiếu
  crash_after_commit_log  chết sau khi ghi GLOBAL_COMMIT -> phải REDO khi khởi động lại
  drop_response           làm xong nhưng "mất reply"     -> lost reply message
  delay_ms                trễ mỗi request (ms)           -> mạng chậm / timeout
Cờ của Coordinator:
  crash_after_votes_collected  chết ở WAIT, chưa ghi quyết định
  crash_after_decision_log     chết sau khi ghi quyết định, chưa gửi
  delay_ms                     trễ mỗi /book

Chạy:  python -m client_chaos.chaos_injector HOTEL crash_after_vote_log
       python -m client_chaos.chaos_injector COORD delay_ms=2000
       python -m client_chaos.chaos_injector reset
       python -m client_chaos.chaos_injector show
"""
import sys
import requests

from client_chaos.supervisor import PORTS, _url

RM_FLAGS = ("crash_before_vote", "crash_after_vote_log", "crash_after_vote_reply",
            "crash_after_commit_log", "drop_response")
COORD_FLAGS = ("crash_after_votes_collected", "crash_after_decision_log")


def arm(target, **flags):
    """Gửi cấu hình chaos tới một service. Ví dụ arm("HOTEL", crash_after_vote_log=True)."""
    allowed = COORD_FLAGS if target == "COORD" else RM_FLAGS
    for key in flags:
        if key != "delay_ms" and key not in allowed:
            raise ValueError(f"{target} không có cờ {key}. Cờ hợp lệ: {allowed + ('delay_ms',)}")
    r = requests.post(_url(target) + "/chaos/config", json=flags, timeout=3)
    r.raise_for_status()
    print(f"[CHAOS] {target} <- {flags}", flush=True)
    return r.json()["config"]


def delay(target, ms):
    """Làm chậm mọi request tới target (ms). Đặt 0 để tắt."""
    return arm(target, delay_ms=ms)


def reset(target):
    """Tắt mọi cờ của một service."""
    flags = {k: False for k in (COORD_FLAGS if target == "COORD" else RM_FLAGS)}
    flags["delay_ms"] = 0
    return arm(target, **flags)


def reset_all():
    for name in PORTS:
        try:
            reset(name)
        except requests.RequestException:
            print(f"[CHAOS] {name} không chạy, bỏ qua", flush=True)


def show():
    for name in PORTS:
        try:
            if name == "COORD":
                cfg = requests.post(_url(name) + "/chaos/config", json={}, timeout=3).json()["config"]
            else:
                cfg = requests.get(_url(name) + "/state", timeout=3).json()["chaos"]
            print(f"[CHAOS] {name}: {cfg}")
        except requests.RequestException:
            print(f"[CHAOS] {name}: không chạy")


def _parse(args):
    """['crash_after_vote_log', 'delay_ms=1500'] -> {'crash_after_vote_log': True, 'delay_ms': 1500}"""
    out = {}
    for a in args:
        if "=" in a:
            k, v = a.split("=", 1)
            out[k] = int(v) if v.isdigit() else v.lower() == "true"
        else:
            out[a] = True
    return out


if __name__ == "__main__":
    args = sys.argv[1:]
    if not args or args[0] == "show":
        show()
    elif args[0] == "reset":
        reset_all() if len(args) == 1 else reset(args[1].upper())
    else:
        arm(args[0].upper(), **_parse(args[1:]))
