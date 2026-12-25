"""Supervisor (Student 3): bật / giết / khởi động lại các tiến trình Coordinator, AIRLINE, HOTEL.

Dùng như module:  from client_chaos import supervisor; supervisor.start("HOTEL")
Hoặc chạy thử:    python -m client_chaos.supervisor
"""
import os, sys, time, shutil, socket, subprocess, threading
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parents[1]      # thư mục gốc repo
STORAGE = ROOT / "storage"                       # nơi lưu WAL + DB của mọi service
PORTS = {"COORD": 8000, "AIRLINE": 8001, "HOTEL": 8002}
ALL = ("AIRLINE", "HOTEL", "COORD")
_procs = {}                                      # name -> subprocess.Popen
QUIET = True                                     # chỉ in các dòng trace bắt đầu bằng "[" (ẩn log uvicorn)


def _url(name):
    return f"http://127.0.0.1:{PORTS[name]}"


def _command(name):
    """Lệnh để chạy một service (giống lệnh gõ tay trên terminal)."""
    if name in ("AIRLINE", "HOTEL"):
        return [sys.executable, "-m", "resource_managers.rm_server",
                "--name", name, "--port", str(PORTS[name])]
    if name == "COORD":
        return [sys.executable, "-m", "coordinator.tp_monitor"]
    raise ValueError(f"Không biết service {name}")


def _pump(stream):
    """Đọc output của tiến trình con, chỉ in các dòng trace như [HOTEL] ..., [COORD] ..."""
    for line in iter(stream.readline, ""):
        if line.startswith("["):
            print(line, end="", flush=True)


def _check_port_free(name):
    """Báo lỗi nếu cổng đang bị một server cũ chiếm (nếu không sẽ nói chuyện nhầm với nó)."""
    try:
        socket.create_connection(("127.0.0.1", PORTS[name]), timeout=0.3).close()
    except OSError:
        return                                   # không ai nghe ở cổng này -> dùng được
    raise RuntimeError(f"Cổng {PORTS[name]} ({name}) đang bị chiếm. Hãy tắt server cũ rồi chạy lại.")


def start(name):
    """Khởi động service nếu nó chưa chạy."""
    if name in _procs and _procs[name].poll() is None:
        return                                   # poll() is None = còn sống -> khỏi start lại
    _check_port_free(name)
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"                # in log ngay, không giữ trong bộ đệm
    env["PYTHONIOENCODING"] = "utf-8"
    env["STORAGE_DIR"] = str(STORAGE)            # mọi service dùng chung thư mục storage của repo
    if QUIET:
        p = subprocess.Popen(_command(name), cwd=str(ROOT), env=env, text=True,
                             encoding="utf-8", errors="replace",
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        threading.Thread(target=_pump, args=(p.stdout,), daemon=True).start()
    else:
        p = subprocess.Popen(_command(name), cwd=str(ROOT), env=env)
    _procs[name] = p
    print(f"[SYSTEM] start {name} (pid {p.pid})", flush=True)


def kill(name):
    """Giết đột ngột (giống kill -9) để mô phỏng crash."""
    p = _procs.get(name)
    if p is None or p.poll() is not None:
        return                                   # chưa từng chạy, hoặc đã tự chết (vd. do cờ chaos)
    p.kill()
    p.wait(timeout=5)
    print(f"[SYSTEM] kill {name}", flush=True)


def restart(name):
    kill(name)
    start(name)


def is_alive(name):
    p = _procs.get(name)
    return p is not None and p.poll() is None


def wait_ready(name, timeout=15.0):
    """Chờ đến khi /health trả READY (đã xong pha 1 recovery)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            r = requests.get(_url(name) + "/health", timeout=0.5)
            if r.ok and r.json().get("status") == "READY":
                return
        except requests.RequestException:
            pass                                 # chưa mở cổng / vừa crash
        time.sleep(0.2)
    raise RuntimeError(f"{name} không READY sau {timeout}s")


def wait_crashed(name, timeout=8.0):
    """Chờ service tự chết (dùng khi bật cờ chaos crash_*)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not is_alive(name):
            print(f"[SYSTEM] {name} đã crash (đúng điểm chaos)", flush=True)
            return
        time.sleep(0.05)
    raise RuntimeError(f"{name} không crash như mong đợi")


def start_all(fresh=False):
    """Bật cả 3 service. fresh=True: xoá storage trước để bắt đầu từ dữ liệu seed."""
    if fresh:
        stop_all()
        for n in ALL:
            _check_port_free(n)                  # kiểm tra trước khi xoá storage
        shutil.rmtree(STORAGE, ignore_errors=True)
    for n in ALL:
        start(n)
    for n in ALL:
        wait_ready(n)


def stop_all():
    for n in ALL:
        kill(n)


if __name__ == "__main__":
    import sys as _s
    if len(_s.argv) == 1:                        # chạy thử thủ công như Bước 1
        start_all()
        print("[SYSTEM] Coordinator + 2 RM READY")
        input("Enter để kill HOTEL...")
        kill("HOTEL")
        input("Enter để restart HOTEL...")
        start("HOTEL")
        wait_ready("HOTEL")
        print("[SYSTEM] HOTEL đã hồi phục")
        input("Enter để tắt hết...")
        stop_all()
    else:                                        # python -m client_chaos.supervisor up   (bật, giữ chạy)
        start_all(fresh="--fresh" in _s.argv)
        print("[SYSTEM] Coordinator + 2 RM READY. Ctrl+C để tắt.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            stop_all()
