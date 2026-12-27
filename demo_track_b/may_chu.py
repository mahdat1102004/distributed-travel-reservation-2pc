# -*- coding: utf-8 -*-
"""Bảng điều khiển demo Track B.

Chương trình này KHÔNG mô phỏng kết quả. Nó bật 3 server thật của đồ án bằng đúng lệnh trong
README, gửi yêu cầu thật, tắt ngang tiến trình thật, rồi đọc lại câu trả lời và các file sổ trên đĩa.
Dữ liệu demo nằm riêng trong demo_track_b/storage, không đụng tới thư mục storage chung của đồ án.
"""
import ast, ctypes, hashlib, http.client, json, os, re, shutil, socket, subprocess, sys
import threading, time, traceback, webbrowser
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
HOME = HERE.parent
DATA = HERE / "storage"                    # .gitignore của đồ án đã bỏ qua mọi thư mục storage/
UI_PORT = int(os.getenv("DEMO_PORT", "8010"))
PORTS = {"COORD": 8000, "AIRLINE": 8001, "HOTEL": 8002}
ALL = ("COORD", "AIRLINE", "HOTEL")
RMS = ("AIRLINE", "HOTEL")
VN = {"COORD": "Coordinator", "AIRLINE": "Airline", "HOTEL": "Hotel"}
NT = os.name == "nt"


def find_repo():
    def good(p):
        return (p / "coordinator" / "tp_monitor.py").is_file() and (p / "resource_managers" / "rm_server.py").is_file()
    if os.getenv("DEMO_REPO"):
        return Path(os.environ["DEMO_REPO"]).resolve()
    for base in (HOME, *HOME.parents):
        if good(base):
            return base
        if good(base / "distributed-travel-reservation-2pc"):
            return base / "distributed-travel-reservation-2pc"
    for child in HOME.parent.iterdir():
        try:
            if child.is_dir() and good(child):
                return child
        except OSError:
            pass
    return None


REPO = find_repo()


class StepError(Exception):
    """Tình huống không chạy được tới cùng. Nội dung hiện thẳng cho người xem."""


class Job:
    """Windows: đóng cửa sổ demo thì mọi server con cũng tắt theo, không để sót tiến trình."""

    def __init__(self):
        self.handle = None
        if not NT:
            return
        from ctypes import wintypes as w
        size, long = ctypes.c_size_t, ctypes.c_int64

        class Basic(ctypes.Structure):
            _fields_ = [("a", long), ("b", long), ("flags", w.DWORD), ("c", size), ("d", size),
                        ("e", w.DWORD), ("f", size), ("g", w.DWORD), ("h", w.DWORD)]

        class Ext(ctypes.Structure):
            _fields_ = [("basic", Basic), ("io", ctypes.c_uint64 * 6), ("p", size), ("j", size),
                        ("pp", size), ("pj", size)]
        self.k = ctypes.WinDLL("kernel32", use_last_error=True)
        self.k.CreateJobObjectW.restype = w.HANDLE
        self.k.SetInformationJobObject.argtypes = [w.HANDLE, ctypes.c_int, ctypes.c_void_p, w.DWORD]
        self.k.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
        info = Ext()
        info.basic.flags = 0x2000                      # KILL_ON_JOB_CLOSE
        self.handle = self.k.CreateJobObjectW(None, None)
        self.k.SetInformationJobObject(self.handle, 9, ctypes.byref(info), ctypes.sizeof(info))

    def add(self, proc):
        if self.handle:
            self.k.AssignProcessToJobObject(self.handle, int(proc._handle))


def rpc(method, port, path, body=None, timeout=15.0):
    """Một lời gọi HTTP thật. Trả về (mã HTTP, nội dung, lỗi, số ms)."""
    began = time.perf_counter()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        data = None if body is None else json.dumps(body).encode()
        conn.request(method, path, data, {"Content-Type": "application/json"} if data else {})
        reply = conn.getresponse()
        raw = reply.read().decode("utf-8", "replace")
        try:
            raw = json.loads(raw)
        except ValueError:
            pass
        return reply.status, raw, None, round((time.perf_counter() - began) * 1000)
    except (OSError, http.client.HTTPException) as exc:
        kind = "timeout" if isinstance(exc, TimeoutError) else "dead"
        return None, None, kind, round((time.perf_counter() - began) * 1000)
    finally:
        conn.close()


def port_owner(port):
    """Tên và PID của chương trình đang giữ cổng (để báo cho người dùng)."""
    try:
        out = subprocess.run(["netstat", "-ano", "-p", "TCP"], capture_output=True, text=True,
                             errors="replace", timeout=8, creationflags=0x08000000 if NT else 0).stdout
        for line in out.splitlines():
            cols = line.split()
            if len(cols) >= 5 and cols[1].endswith(":%d" % port) and cols[3].upper().startswith("LISTEN"):
                task = subprocess.run(["tasklist", "/FI", "PID eq " + cols[4], "/FO", "CSV", "/NH"],
                                      capture_output=True, text=True, errors="replace", timeout=8,
                                      creationflags=0x08000000).stdout
                return "%s (PID %s)" % (task.split('"')[1] if '"' in task else "chương trình khác", cols[4])
    except Exception:
        pass
    return "một chương trình khác"


class Server:
    def __init__(self, name):
        self.name, self.port = name, PORTS[name]
        self.proc = None
        self.ready = False
        self.may_die = False          # đã gài lỗi "crash": tự tắt là đúng ý
        self.why = "Chưa bật"
        self.last_error = ""

    @property
    def alive(self):
        return self.proc is not None and self.proc.poll() is None


class Machine:
    """Ba server thật + thư mục dữ liệu riêng của trang demo."""

    def __init__(self):
        self.job = Job()
        self.srv = {n: Server(n) for n in ALL}
        self.console = deque(maxlen=4000)
        self.count = 0
        self.storage = DATA
        self.clean = False
        self.rm_env = {}
        self.live = {n: None for n in RMS}
        self.flags = {n: {} for n in ALL}
        self.disk = threading.Lock()              # không đọc file kho khi server có thể đang thay file
        self.lock = threading.RLock()
        self.problem = None
        threading.Thread(target=self.poll, daemon=True).start()

    # ------------------------------------------------------------ tiến trình
    def command(self, name):
        if name == "COORD":
            return ["-m", "coordinator.tp_monitor"]
        return ["-m", "resource_managers.rm_server", "--name", name, "--port", str(PORTS[name])]

    def env(self, extra=None):
        env = {k: v for k, v in os.environ.items() if k not in (
            "COORD_PORT", "COORD_URL", "AIRLINE_URL", "HOTEL_URL", "BIND_HOST", "COORDINATOR_TIMEOUT",
            "DECISION_RETRY_INTERVAL", "RECOVERY_POLL_INTERVAL", "COORD_RETRY_TRANSPORT", "PYTHONPATH")}
        env.update(PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8", PYTHONUTF8="1",
                   PYTHONDONTWRITEBYTECODE="1", STORAGE_DIR=str(self.storage),
                   COORD_URL="http://127.0.0.1:8000", AIRLINE_URL="http://127.0.0.1:8001",
                   HOTEL_URL="http://127.0.0.1:8002")
        env.update(extra or {})
        return env

    def popen(self, args, extra=None):
        proc = subprocess.Popen([sys.executable, *args], cwd=str(REPO), env=self.env(extra),
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                text=True, encoding="utf-8", errors="replace",
                                creationflags=0x08000000 if NT else 0)
        self.job.add(proc)
        return proc

    def say(self, src, line, level="trace"):
        with self.lock:
            self.count += 1
            self.console.append(dict(i=self.count, t=datetime.now().strftime("%H:%M:%S.%f")[:-3],
                                     src=src, line=line, lv=level))

    def pump(self, srv, proc):
        for line in iter(proc.stdout.readline, ""):
            line = line.rstrip()
            if line.startswith("["):
                src = line[1:line.index("]")] if "]" in line else srv.name
                self.say(src if src in ALL or src == "SYSTEM" else srv.name, line)
            elif line.startswith(("WARNING", "ERROR:root")):
                self.say(srv.name, re.sub(r"^(WARNING|ERROR):root:", "", line), "warn")
            elif re.match(r"^\w*(Error|Exception)\b.*:", line):
                srv.last_error = line
                self.say(srv.name, line, "err")

    def port_busy(self, port):
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                return True
        return False

    def spawn(self, name, extra=None):
        srv = self.srv[name]
        if srv.alive:
            return srv
        for _ in range(20):
            if not self.port_busy(srv.port):
                break
            time.sleep(0.1)
        else:
            who = port_owner(srv.port)
            self.problem = dict(port=srv.port, who=who)
            raise StepError("Cổng %d đang bị %s chiếm. Hãy đóng chương trình đó rồi thử lại." % (srv.port, who))
        self.problem = None
        srv.ready, srv.may_die, srv.why, srv.last_error = False, False, "Đang khởi động", ""
        self.flags[name] = {}
        self.disk.acquire()                       # chờ lượt đọc file kho xong rồi mới bật
        try:
            srv.proc = self.popen(self.command(name), {**(self.rm_env if name in RMS else {}), **(extra or {})})
        finally:
            self.disk.release()
        threading.Thread(target=self.pump, args=(srv, srv.proc), daemon=True).start()
        return srv

    def wait_ready(self, names, timeout=30.0):
        end = time.monotonic() + timeout
        for name in names:
            srv = self.srv[name]
            while True:
                if not srv.alive:
                    raise StepError("%s không khởi động được. %s" % (VN[name], srv.last_error))
                code, body, _, _ = rpc("GET", srv.port, "/health", timeout=0.5)
                if code == 200 and body.get("status") == "READY":
                    srv.ready, srv.why = True, ""
                    break
                if srv.last_error or time.monotonic() > end:      # đã báo lỗi thì chờ thêm cũng vô ích
                    time.sleep(0.1)
                    raise StepError("%s chưa sẵn sàng để nhận việc. %s" % (VN[name], srv.last_error))
                time.sleep(0.05)

    def kill(self, name, why="Đã bị tắt ngang"):
        srv = self.srv[name]
        if srv.alive:
            srv.may_die = True
            kill_tree(srv.proc) if sys.prefix != sys.base_prefix else srv.proc.kill()
            srv.proc.wait(10)
        srv.ready, srv.why = False, why
        self.flags[name] = {}

    def stop_all(self):
        for name in ALL:
            self.kill(name, "Chưa bật")

    def reset(self, rm_env=None):
        """Kho mới + sổ trống + ba server mới."""
        self.stop_all()
        self.clean = False
        for attempt in range(10):
            try:
                if DATA.exists():
                    shutil.rmtree(DATA)
                self.storage = DATA
                break
            except OSError:
                time.sleep(0.2)
        else:                                     # có chương trình khác giữ file cũ: dùng thư mục mới
            self.storage = DATA / ("lan_%d" % time.time())
        self.storage.mkdir(parents=True, exist_ok=True)
        self.console.clear()
        self.live = {n: None for n in RMS}
        self.rm_env = dict(rm_env or {})
        for name in ALL:
            self.spawn(name)
        self.wait_ready(ALL)
        self.clean = True

    # ------------------------------------------------------------ dữ liệu
    def path(self, name):
        if name == "COORD":
            return self.storage / "coord_wal.log"
        return self.storage / name / (name + "_wal.log")

    def rows(self, name, tx=None):
        """Các dòng sổ đọc thẳng từ file trên đĩa. Dòng cuối ghi dở được đánh dấu bad."""
        try:
            raw = self.path(name).read_bytes()
        except OSError:
            return []
        out = []
        for line in raw.splitlines(keepends=True):
            try:
                if not line.endswith(b"\n"):
                    raise ValueError
                row = json.loads(line)
            except ValueError:
                row = dict(bad=True, type="(dòng hỏng)", tx_id="", raw=line.decode("utf-8", "replace")[:120])
            out.append(row)
        return [r for r in out if r.get("tx_id") == tx] if tx else out

    def types(self, name, tx):
        return [r["type"] for r in self.rows(name, tx)]

    def state(self, name, timeout=2.0):
        """Trạng thái thật: hỏi server nếu còn sống, đọc file kho trên đĩa nếu server đã tắt."""
        srv = self.srv[name]
        if srv.alive and srv.ready:
            code, body, _, _ = rpc("GET", srv.port, "/state", timeout=timeout)
            if code == 200:
                return dict(body, src="live")
        if not srv.alive:
            with self.disk:
                if not srv.alive:
                    try:
                        body = json.loads((self.storage / name / (name + "_db.json")).read_text("utf-8"))
                        return dict(resources=body["resources"], applied_lsn=body["applied_lsn"], locks={},
                                    tentative={}, tx_history={}, chaos={}, src="disk")
                    except (OSError, ValueError, KeyError):
                        pass
        return None

    def poll(self):
        while True:
            try:
                for name in ALL:
                    srv = self.srv[name]
                    if srv.proc is not None and not srv.alive and srv.ready:
                        srv.ready = False
                        srv.why = "Đã sập (lỗi cố ý)" if srv.may_die else "Tự tắt bất thường"
                        self.flags[name] = {}
                for name in RMS:
                    got = self.state(name, 0.6)
                    if got is not None or not self.srv[name].alive:
                        self.live[name] = got
                        if got and got["src"] == "live":
                            self.flags[name] = {k: v for k, v in got["chaos"].items() if v}
            except Exception:
                pass
            time.sleep(0.3)

    def focus(self, tx=None):
        rows = self.rows("COORD")
        if not tx:
            starts = [r["tx_id"] for r in rows if r.get("type") == "START_2PC"]
            tx = starts[-1] if starts else None
        return tx

    def view(self, tx=None):
        """Ảnh chụp trạng thái để vẽ lên màn hình."""
        tx = self.focus(tx)
        out = dict(tx=tx, srv={}, rm={}, chain={}, logs={}, storage=str(self.storage))
        for name in ALL:
            srv = self.srv[name]
            out["srv"][name] = dict(alive=srv.alive, ready=srv.ready, pid=srv.proc.pid if srv.alive else None,
                                    port=srv.port, why=srv.why, bad=srv.why == "Tự tắt bất thường",
                                    flags=[k if v is True else "%s=%s" % (k, v) for k, v in self.flags[name].items()])
            rows = self.rows(name)
            out["logs"][name] = [slim(r) for r in rows[-7:]]
            out["chain"][name] = [r["type"] for r in rows if tx and r.get("tx_id") == tx]
            if name in RMS:
                out["rm"][name] = stock_view(self.live[name])
        return out


def kill_tree(proc):
    if NT:
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True,
                       creationflags=0x08000000)
    else:
        proc.kill()


def slim(row):
    keys = ("lsn", "ts", "type", "tx_id", "resource_id", "before", "after", "reason", "message", "presumed", "bad", "raw")
    out = {k: row[k] for k in keys if row.get(k) is not None}
    if row.get("ts"):                             # Coordinator ghi giờ quốc tế, Airline/Hotel ghi giờ máy
        out["clock"] = datetime.fromisoformat(row["ts"]).astimezone().strftime("%H:%M:%S.%f")[:-3]
    return out


def stock_view(state):
    if not state:
        return None
    items = {}
    for rid, info in state["resources"].items():
        owner = state["locks"].get(rid)
        temp = next((t for t in state["tentative"].values() if t["resource_id"] == rid), None)
        items[rid] = dict(n=info["available"], lock=owner, temp=[temp["before"], temp["after"]] if temp else None)
    return dict(items=items, src=state["src"], lsn=state.get("applied_lsn"))


M = Machine()


# ====================================================================== một lượt chạy tình huống
class Reply:
    """Kết quả một lời gọi, kể cả khi đang chờ."""

    def __init__(self, entry):
        self.e, self.done = entry, threading.Event()

    def wait(self, timeout=40):
        self.done.wait(timeout)
        return self

    code = property(lambda s: s.e["code"])
    body = property(lambda s: s.e["resp"] if isinstance(s.e["resp"], dict) else {})
    status = property(lambda s: s.body.get("status"))
    tx = property(lambda s: s.body.get("tx_id"))
    err = property(lambda s: s.e["err"])


class Run:
    """Các thao tác mà một bước demo được phép làm. Mỗi thao tác tự ghi lại bằng chứng."""

    def __init__(self, bag, out, since=0):
        self.v, self.out, self.since, self.bad = bag, out, since, False

    tx = property(lambda s: s.v.get("tx"), lambda s, x: s.v.__setitem__("tx", x))

    def add(self, **entry):
        self.out.append(entry)
        return entry

    # ---- khách hàng
    def trip(self, flight="VN123", hotel="REX_101", fq=1, hq=1, token=None):
        token = token or "An-" + os.urandom(4).hex()
        return dict(idempotency_token=token, flight_id=flight, flight_qty=fq, hotel_id=hotel, hotel_qty=hq)

    def call(self, title, path, body=None, target="COORD", method=None, timeout=20.0, bg=False, keep=True):
        method = method or ("GET" if body is None else "POST")
        entry = self.add(k="call", title=title, method=method, url="http://127.0.0.1:%d%s" % (PORTS[target], path),
                         body=body, code=None, resp=None, err=None, ms=None, wait=True)
        reply = Reply(entry)
        M.clean = False

        def go():
            entry["code"], entry["resp"], entry["err"], entry["ms"] = rpc(method, PORTS[target], path, body, timeout)
            entry["wait"] = False
            reply.done.set()
        if bg:
            threading.Thread(target=go, daemon=True).start()
        else:
            go()
            if keep and reply.tx and path != "/chaos/config":
                self.tx = reply.tx
        return reply

    def reply(self, title, reply):
        reply.wait()
        self.add(**dict(reply.e, title=title, again=True))
        if reply.tx:
            self.tx = reply.tx

    def tool(self, title, *args, timeout=60):
        """Chạy đúng công cụ dòng lệnh của Student 3."""
        M.clean = False
        entry = self.add(k="cmd", title=title, cmd="python -m " + " ".join(args), out=[], wait=True, code=None)
        proc = M.popen(["-m", *args])
        for line in iter(proc.stdout.readline, ""):
            entry["out"].append(line.rstrip())
        entry["code"] = proc.wait(timeout)
        entry["wait"] = False
        if entry["code"] != 0:
            raise StepError("Lệnh %s báo lỗi." % entry["cmd"])
        return entry["out"]

    # ---- gây lỗi, bật, tắt
    def fault(self, target, why, tool=False, **flags):
        M.clean = False
        if any(k.startswith("crash") and v for k, v in flags.items()):
            M.srv[target].may_die = True
        if tool:
            self.tool(why, "client_chaos.chaos_injector", target,
                      *[k if v is True else "%s=%s" % (k, v) for k, v in flags.items()])
        else:
            code, body, err, _ = rpc("POST", PORTS[target], "/chaos/config", flags, 5)
            if code != 200:
                raise StepError("Không gài được lỗi vào %s (%s)." % (VN[target], err or code))
            if why:
                self.add(k="act", icon="fault", title=why, detail="POST http://127.0.0.1:%d/chaos/config  %s"
                         % (PORTS[target], json.dumps(flags)))
        if target == "COORD":
            M.flags["COORD"] = {k: v for k, v in {**M.flags["COORD"], **flags}.items() if v}

    def kill(self, *names, why=None):
        M.clean = False
        ids = ", ".join("%s (PID %d)" % (VN[n], M.srv[n].proc.pid) for n in names if M.srv[n].alive)
        for name in names:
            M.kill(name)
        self.add(k="act", icon="kill", title=why or "Tắt ngang " + " và ".join(VN[n] for n in names),
                 detail="Dừng đột ngột tiến trình " + ids)

    def start(self, *names, why=None):
        M.clean = False
        for name in names:
            M.spawn(name)
        M.wait_ready(names)
        self.add(k="act", icon="start", title=why or "Bật lại " + " và ".join(VN[n] for n in names),
                 detail="   ·   ".join("python " + " ".join(M.command(n)) for n in names))

    def start_refused(self, name):
        """Bật một server mà ta mong là nó từ chối chạy. Trả về dòng lỗi."""
        M.spawn(name)
        srv = M.srv[name]
        srv.may_die = True
        end = time.monotonic() + 25
        while srv.alive and time.monotonic() < end:
            time.sleep(0.05)
        time.sleep(0.2)
        gone = not srv.alive
        if not gone:
            M.kill(name)
        srv.why = "Từ chối khởi động"
        self.add(k="act", icon="start", title="Thử bật lại " + VN[name], detail="python " + " ".join(M.command(name)))
        return srv.last_error if gone else ""

    def dead(self, name, timeout=12):
        """Chờ server sập đúng chỗ đã gài."""
        end = time.monotonic() + timeout
        while M.srv[name].alive:
            if time.monotonic() > end or self.has("Vote timeout"):
                raise StepError("%s không sập như đã gài." % VN[name])
            time.sleep(0.03)
        M.srv[name].ready, M.srv[name].why = False, "Đã sập (lỗi cố ý)"
        M.flags[name] = {}
        time.sleep(0.15)

    def reset(self, **rm_env):
        """Kho mới giữa hai bước, hoặc khi cần cấu hình riêng."""
        if not (M.clean and M.rm_env == rm_env and all(s.alive for s in M.srv.values())):
            M.reset(rm_env)

    # ---- chờ và quan sát
    def until(self, cond, what, timeout=15.0):
        end = time.monotonic() + timeout
        while True:
            try:
                if cond():
                    return
            except (TypeError, KeyError, AttributeError):
                pass
            for srv in M.srv.values():
                if srv.proc is not None and not srv.alive and not srv.may_die:
                    raise StepError("%s tự tắt giữa chừng, không phải do tình huống này. Thường là vì phần mềm "
                                    "diệt virus giữ file sổ đúng lúc đang ghi. Bấm Làm lại từ đầu." % VN[srv.name])
            if time.monotonic() > end:
                raise StepError("Chờ %s quá %d giây." % (what, timeout))
            time.sleep(0.04)

    def quiet(self, timeout=25.0):
        """Chờ hai kho không còn khóa nào."""
        def ok():
            states = [M.state(n) for n in RMS if M.srv[n].alive]
            return all(s and not s["locks"] and not s["tentative"] for s in states)
        self.until(ok, "hai kho mở khóa", timeout)

    def complete(self, tx=None, timeout=25.0):
        self.until(lambda: "TX_COMPLETE" in M.types("COORD", tx or self.tx), "Coordinator đóng sổ", timeout)

    def lines(self):
        return [c for c in list(M.console) if c["i"] > self.since]

    def has(self, pattern):
        return next((c for c in self.lines() if re.search(pattern, c["line"])), None)

    def line(self, pattern, caption, timeout=3.0):
        """Tìm một dòng server THẬT đã in ra trong bước này."""
        end = time.monotonic() + timeout
        while not (hit := self.has(pattern)) and time.monotonic() < end:
            time.sleep(0.05)
        if hit:
            self.add(k="line", src=hit["src"], line=hit["line"], t=hit["t"], cap=caption)
        else:
            self.check("Server có in dòng: " + caption, False, "không thấy")

    def snap(self, title):
        for name in RMS:
            M.live[name] = M.state(name)
        view = M.view(self.tx)
        self.add(k="snap", title=title, view=dict(srv=view["srv"], rm=view["rm"], chain=view["chain"]))

    def log(self, title, name="COORD", tx=None):
        self.add(k="log", title=title, name=name, path=str(M.path(name)),
                 rows=[slim(r) for r in M.rows(name, tx if tx is not None else self.tx)])

    def raw(self, title, name="COORD", n=2):
        try:
            text = M.path(name).read_bytes().decode("utf-8", "replace")
        except OSError:
            text = ""
        rows = text.split("\n")
        cut = rows[-1] != ""
        rows = rows if cut else rows[:-1]
        self.add(k="raw", title=title, name=name, path=str(M.path(name)), rows=rows[-n:], cut=cut)

    def timeline(self, title):
        rows = []
        for name in ALL:
            for r in M.rows(name, self.tx):
                rows.append(dict(slim(r), who=name, at=datetime.fromisoformat(r["ts"]).timestamp()))
        rows.sort(key=lambda r: r["at"])
        first = rows[0]["at"]
        for r in rows:
            r["ms"] = round((r["at"] - first) * 1000, 1)
            r["clock"] = datetime.fromtimestamp(r["at"]).strftime("%H:%M:%S.%f")
        self.add(k="time", title=title, rows=rows)
        return {(r["who"], r["type"]): r["at"] for r in rows}

    # ---- tự kiểm tra
    def check(self, text, ok, got=""):
        self.add(k="check", text=text, ok=bool(ok), got=str(got))
        self.bad = self.bad or not ok
        return ok

    def check_log(self, *want, name="COORD", tx=None):
        got = M.types(name, tx or self.tx)
        self.check("Sổ của %s ghi đúng: %s" % (VN[name], " → ".join(want)), got == list(want), " → ".join(got) or "trống")

    def stock(self, note="", **want):
        """So kho thật với con số mong đợi."""
        self.quiet()
        got, unit = {}, {"VN123": "ghế", "VJ456": "ghế", "REX_101": "phòng", "SOLD_OUT_999": "phòng"}
        for name in RMS:
            state = M.live[name] = M.state(name)
            for rid, info in (state or {}).get("resources", {}).items():
                got[rid] = info["available"]
        text = ", ".join("%s %s còn %s" % (unit[r], r, n) for r, n in want.items())
        self.check("Kho: " + text + (". " + note if note else ""), all(got.get(r) == n for r, n in want.items()),
                   ", ".join("%s=%s" % (r, got.get(r)) for r in want))


# ====================================================================== điều phối các lượt chạy
sys.path.insert(0, str(HERE))
import tinh_huong as TH                                                       # noqa: E402

BY_ID = {s["id"]: s for s in TH.TINH_HUONG}


class Boss:
    def __init__(self):
        self.lock = threading.Lock()
        self.busy = None
        self.stop = False
        self.res = {}
        self.bags = {}
        self.feed = []
        self.hand = {}
        self.test = dict(kind=None, wait=False, out=[], cases=[], code=None, secs=None, title="")
        self.test_proc = None
        self.epoch = 0

    def run(self, kind, work, **info):
        with self.lock:
            if self.busy:
                return False
            self.busy, self.stop = dict(kind=kind, **info), False

        def go():
            try:
                work()
            except StepError as exc:
                self.busy["error"] = str(exc)
                self.note = str(exc)
            except Exception:
                traceback.print_exc()
            finally:
                self.busy = None
        threading.Thread(target=go, daemon=True).start()
        return True

    note = None

    def blank(self, sid):
        self.res[sid] = dict(st="", steps=[dict(st="", out=[], lines=[], secs=None) for _ in BY_ID[sid]["buoc"]])
        self.bags[sid] = {}

    def prepare(self, sid=None):
        self.note = None
        if not M.clean or not all(s.alive for s in M.srv.values()) or M.rm_env:
            M.reset()

    def hiccup(self, sid, i):
        """Bước này hỏng vì máy tính, không phải vì đồ án? Trả về lời giải thích, hoặc None."""
        item = self.res[sid]["steps"][i]
        if any(s.proc is not None and not s.alive and not s.may_die for s in M.srv.values()):
            return "một server bị chương trình khác trên máy làm tắt"
        slow = max([e.get("ms") or 0 for e in item["out"] if e["k"] == "call"] + [0])
        if any(e["k"] == "check" and "chưa sẵn sàng để nhận việc" in str(e["text"]) for e in item["out"]):
            return "một server không khởi động xong"
        late = any("Vote timeout" in c["line"] for c in item["lines"]) and not BY_ID[sid]["quahan"]
        if slow > 7500 or late or any("quá" in str(e.get("text")) and "giây." in str(e.get("text"))
                                      for e in item["out"] if e["k"] == "check" and not e["ok"]):
            return "máy tính bị đứng mạng nội bộ nhiều giây giữa lúc chạy"
        return None

    def step(self, sid, i):
        """Chạy một bước. Nếu hỏng do máy tính thì ghi rõ và tự chạy lại tình huống, tối đa 2 lần."""
        ok, at = self.once(sid, i), i
        for _ in range(2):
            why = None if ok or self.stop else self.hiccup(sid, at)
            if not why:
                break
            self.busy["redo"] = why
            for at in range(i + 1):
                ok = self.once(sid, at)
                if not ok:
                    break
            self.res[sid]["redo"] = why
        return ok

    def once(self, sid, i):
        scen = BY_ID[sid]
        if i == 0:
            self.blank(sid)
        res, item = self.res[sid], self.res[sid]["steps"][i]
        self.busy.update(sid=sid, step=i)
        self.current = sid
        item.update(st="run", out=[], lines=[], secs=None)
        res["st"] = "run"
        began = time.monotonic()
        try:
            if i == 0:
                self.prepare()
                began = time.monotonic()
            run = Run(self.bags[sid], item["out"], M.count)
            scen["buoc"][i]["fn"](run)
            ok = not run.bad
        except StepError as exc:
            ok = False
            item["out"].append(dict(k="check", text=str(exc), ok=False, got=""))
        except Exception as exc:
            traceback.print_exc()
            ok = False
            item["out"].append(dict(k="check", text="Lỗi của trang demo: %r" % exc, ok=False, got=""))
        gone = [VN[s.name] for s in M.srv.values() if s.proc is not None and not s.alive and not s.may_die]
        if not ok and gone and "tự tắt giữa chừng" not in str(item["out"][-1].get("text")):
            item["out"].append(dict(k="text", text="%s đã tự tắt giữa chừng, không phải do tình huống này gây ra. Thường là vì "
                                    "phần mềm diệt virus giữ file sổ đúng lúc đang ghi. Bấm Làm lại từ đầu." % ", ".join(gone)))
        time.sleep(0.12)
        since = run.since if "run" in locals() else M.count
        item["lines"] = [c for c in list(M.console) if c["i"] > since]
        item["secs"] = round(time.monotonic() - began, 1)
        item["st"] = "ok" if ok else "fail"
        res["st"] = "fail" if not ok else "ok" if i == len(scen["buoc"]) - 1 else "part"
        return ok

    current = None

    def play(self, sid, start=0, pause=0.0):
        for i in range(start, len(BY_ID[sid]["buoc"])):
            if self.stop or not self.step(sid, i):
                return
            if pause:
                time.sleep(pause)

    def suite(self, ids):
        for n, sid in enumerate(ids):
            if self.stop:
                return
            self.busy.update(n=n + 1, total=len(ids))
            self.play(sid)

    # ---------------------------------------------------------------- tự thao tác
    def manual(self, req):
        op = req["op"]
        out = self.feed
        run = Run(self.hand, out, M.count)
        if len(out) > 60:
            del out[:20]
        try:
            if op == "reset":
                M.reset()
                out.clear()
                self.hand.clear()
                run.add(k="act", icon="start", title="Kho mới, sổ trống, ba server vừa bật lại", detail="")
            elif op in ("begin_transaction", "book"):
                trip = run.trip(str(req["flight"]), str(req["hotel"]), int(req["fq"]), int(req["hq"]),
                                self.hand.get("token") if req.get("same") else None)
                self.hand["token"], self.hand["trip"] = trip["idempotency_token"], trip
                run.call("Khách gửi " + ("BEGIN" if op[0] == "b" and op != "book" else "/book"), "/" + op, trip)
            elif op == "again":
                if self.hand.get("trip"):
                    run.call("Gửi lại y nguyên yêu cầu vừa rồi (cùng token)", "/book", self.hand["trip"])
            elif op in ("end_transaction", "abort_transaction"):
                run.call("Khách gửi " + op.split("_")[0].upper(), "/" + op, {"tx_id": self.hand.get("tx") or "Tx_khong_co"})
            elif op == "crowd":
                run.tool("%d khách đặt cùng một lúc" % int(req["n"]), "client_chaos.rpc_client", "--n", str(int(req["n"])),
                         "--flight", str(req["flight"]), "--hotel", str(req["hotel"]), "--timeout", "10")
            elif op == "fault":
                flag, name = req["flag"], req["name"]
                if flag == "reset":
                    run.tool("Gỡ mọi lỗi đã gài", "client_chaos.chaos_injector", "reset")
                    M.flags["COORD"] = {}
                else:
                    ms = flag.startswith("delay_ms=")
                    run.fault(name, "Gài lỗi vào " + VN[name], tool=True,
                              **({"delay_ms": int(flag[9:])} if ms else {flag: True}))
            elif op == "kill":
                run.kill(req["name"])
            elif op == "start":
                run.start(req["name"])
        except StepError as exc:
            run.check(str(exc), False)

    # ---------------------------------------------------------------- kiểm thử tự động
    def run_test(self, kind):
        base = ["-m", "pytest", "-v", "-p", "no:cacheprovider", "--color=no"]
        title, shown = "", ""
        if kind == "s1":
            args = base + ["tests/test_coord_mock.py", "tests/test_coord_integration.py"]
            title, shown = "Kiểm thử của Student 1", "python -m pytest -v tests/test_coord_mock.py tests/test_coord_integration.py"
        elif kind == "s2":
            args = base + ["tests/test_rm_standalone.py", "tests/test_rm_workbench.py"]
            title, shown = "Kiểm thử của Student 2", "python -m pytest -v tests/test_rm_standalone.py tests/test_rm_workbench.py"
        elif kind == "all":
            args, title, shown = base, "Toàn bộ kiểm thử của đồ án", "python -m pytest -v"
        else:
            M.stop_all()
            M.clean = False
            box = DATA / "kich_ban_tu_dong"
            args = ["-c", "import sys,pathlib\nfrom client_chaos import supervisor as s\ns.STORAGE=pathlib.Path(sys.argv[1])\n"
                    "from client_chaos import demo_scenarios as d\nsys.exit(0 if d.run(list(d.SCENARIOS)) else 1)", str(box)]
            title, shown = "10 kịch bản lỗi tự động của Student 3", "python -m client_chaos.demo_scenarios"
        self.test = dict(kind=kind, wait=True, out=[], cases=[], code=None, secs=None, title=title, cmd=shown)
        began, num, why = time.monotonic(), "", {}
        proc = self.test_proc = M.popen(args)
        for line in iter(proc.stdout.readline, ""):
            line = line.rstrip()
            self.test["out"].append(line)
            self.test["secs"] = round(time.monotonic() - began)
            if m := re.match(r"^(tests\S+)::(\S.*?) (PASSED|FAILED|ERROR|SKIPPED)", line):
                self.test["cases"].append(dict(name=m[2], group=m[1], ok=m[3] == "PASSED"))
            elif m := re.match(r"^\[SYSTEM\] KỊCH BẢN (\d+):", line):
                num = m[1]
            elif m := re.match(r"^\[SYSTEM\]   FAIL: (.*)", line):
                why[num] = m[1]
            elif m := re.match(r"^\[SYSTEM\] (PASS|FAIL)  ((\d+)\. .*)", line):
                self.test["cases"].append(dict(name=m[2] + (". Lý do hỏng: " + why[m[3]] if m[3] in why else ""),
                                               group="kịch bản", ok=m[1] == "PASS"))
        self.test["code"] = proc.wait(30)
        self.test["secs"] = round(time.monotonic() - began)
        self.test["wait"] = False
        if kind == "scen":
            shutil.rmtree(box, ignore_errors=True)

    def halt(self):
        self.stop = True
        if self.test["wait"] and self.test_proc:
            kill_tree(self.test_proc)


BOSS = Boss()


# ====================================================================== mã nguồn thật để đối chiếu
def source(ref):
    """'thư_mục/file.py::Lớp.hàm' -> đúng đoạn mã đang chạy, kèm số dòng."""
    file, _, name = ref.partition("::")
    text = (REPO / file).read_text("utf-8")
    node = ast.parse(text)
    for part in name.split("."):
        node = next(n for n in node.body if getattr(n, "name", None) == part)
    first = min([node.lineno] + [d.lineno for d in getattr(node, "decorator_list", [])])
    return dict(file=file, name=name, first=first, lines=text.splitlines()[first - 1:node.end_lineno])


REFS = {c for s in TH.TINH_HUONG for c in s["code"]}
DOCS = {"report": ("docs/design_report_2pages.pdf", "application/pdf"),
        "trace": ("docs/sample_trace_output.txt", "text/plain; charset=utf-8"),
        "readme": ("README.md", "text/plain; charset=utf-8"),
        "s1": ("docs/student1_report.md", "text/plain; charset=utf-8"),
        "s2": ("docs/student2_design_notes.md", "text/plain; charset=utf-8")}


def meta():
    scen = [{k: v for k, v in s.items() if k != "buoc"} |
            {"buoc": [dict(ten=b["ten"], noi=b["noi"]) for b in s["buoc"]]} for s in TH.TINH_HUONG]
    return dict(scen=scen, nhom=TH.NHOM, yeucau=TH.YEU_CAU, repo=str(REPO), python=sys.version.split()[0],
                docs={k: (REPO / v[0]).is_file() for k, v in DOCS.items()})


def snapshot(sid):
    tx = None
    if BOSS.busy is None or BOSS.busy.get("kind") != "test":
        tx = BOSS.bags.get(BOSS.current, {}).get("tx") if BOSS.current else None
        if tx and not any(M.rows(n, tx) for n in ALL):
            tx = None
    out = dict(busy=BOSS.busy, note=BOSS.note, problem=M.problem, clean=M.clean, live=M.view(tx), current=BOSS.current,
               sum={k: v["st"] for k, v in BOSS.res.items()}, con=list(M.console)[-60:])
    if sid == "*manual":
        out["feed"], out["hand"] = BOSS.feed[-40:], {k: BOSS.hand.get(k) for k in ("tx", "token")}
    elif sid == "*test":
        out["test"] = BOSS.test
    elif sid in BOSS.res:
        out["res"] = BOSS.res[sid]
    return out


class Web(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def give(self, data, kind="application/json; charset=utf-8", code=200):
        if not isinstance(data, (bytes, bytearray)):
            data = data.encode() if isinstance(data, str) else json.dumps(data, ensure_ascii=False).encode()
        try:
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
        except OSError:
            pass

    def local(self):
        """Chỉ nhận yêu cầu mở từ chính máy này, không cho trang web khác gọi vào."""
        return self.headers.get("Host", "") in ("127.0.0.1:%d" % UI_PORT, "localhost:%d" % UI_PORT)

    def do_GET(self):
        url = urlsplit(self.path)
        ask = {k: v[0] for k, v in parse_qs(url.query).items()}
        if not self.local():
            return self.give("Không được phép", "text/plain; charset=utf-8", 403)
        if url.path == "/":
            return self.give((HERE / "giao_dien.html").read_bytes(), "text/html; charset=utf-8")
        if url.path == "/api/ping":
            return self.give({"demo": "track-b"})
        if url.path == "/api/meta":
            return self.give(meta())
        if url.path == "/api/state":
            for _ in range(5):
                try:
                    text = json.dumps(snapshot(ask.get("sid")), ensure_ascii=False)
                    break
                except RuntimeError:
                    time.sleep(0.01)
            else:
                return self.give({"same": True})
            tag = hashlib.md5(text.encode()).hexdigest()
            return self.give({"same": True} if ask.get("tag") == tag else '{"tag":"%s",%s' % (tag, text[1:]))
        if url.path == "/api/code" and ask.get("ref") in REFS:
            try:
                return self.give(source(ask["ref"]))
            except (OSError, StopIteration, SyntaxError):
                return self.give({"file": ask["ref"], "lines": ["Không tìm thấy đoạn mã này."], "first": 1})
        if url.path.startswith("/file/") and url.path[6:] in ALL:
            file = M.path(url.path[6:])
            try:
                raw = file.read_bytes()
            except OSError:
                raw = "(chưa có file này)".encode()
            return self.give(("%s\n%s\n\n" % (file, "-" * 100)).encode() + raw, "text/plain; charset=utf-8")
        if url.path.startswith("/doc/") and url.path[5:] in DOCS:
            file, kind = DOCS[url.path[5:]]
            try:
                return self.give((REPO / file).read_bytes(), kind)
            except OSError:
                pass
        self.give("Không có trang này", "text/plain; charset=utf-8", 404)

    def do_POST(self):
        size = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(min(size, 20000))
        if not self.local() or self.headers.get("X-Demo") != "1":
            return self.give({"error": "Không được phép"}, code=403)
        try:
            req = json.loads(raw or b"{}")
            ok = self.act(urlsplit(self.path).path, req)
        except (KeyError, ValueError, TypeError) as exc:
            return self.give({"error": str(exc)}, code=400)
        self.give({"ok": ok is not False})

    def act(self, path, req):
        sid = req.get("sid")
        if path == "/api/prepare":
            if BOSS.busy or (M.clean and not M.rm_env and all(s.alive for s in M.srv.values())):
                return False
            return BOSS.run("prep", BOSS.prepare)
        if path == "/api/step":
            i = int(req["i"])
            done = BOSS.res.get(sid, {}).get("steps", [])
            if sid not in BY_ID or not 0 <= i < len(BY_ID[sid]["buoc"]):
                raise ValueError("Không có bước này")
            if i and (BOSS.current != sid or len(done) <= i or done[i - 1]["st"] != "ok"):
                return False
            return BOSS.run("step", lambda: BOSS.step(sid, i), sid=sid, step=i)
        if path == "/api/play":
            start = int(req.get("i") or 0) if BOSS.current == sid else 0
            return BOSS.run("play", lambda: BOSS.play(sid, start, 0.5), sid=sid, step=start)
        if path == "/api/suite":
            ids = [s for s in req["ids"] if s in BY_ID]
            return BOSS.run("suite", lambda: BOSS.suite(ids), n=0, total=len(ids))
        if path == "/api/test":
            if req["kind"] not in ("s1", "s2", "all", "scen"):
                raise ValueError("Không có bài kiểm thử này")
            return BOSS.run("test", lambda: BOSS.run_test(req["kind"]))
        if path == "/api/manual":
            if BOSS.busy:
                return False
            BOSS.current = None
            if req["op"] in ("reset", "kill", "start"):
                return BOSS.run("manual", lambda: BOSS.manual(req))
            threading.Thread(target=BOSS.manual, args=(req,), daemon=True).start()
            return True
        if path == "/api/stop":
            BOSS.halt()
            return True
        if path == "/api/quit":
            threading.Thread(target=shutdown, daemon=True).start()
            return True
        return False


WEB = None


def shutdown():
    time.sleep(0.3)
    BOSS.halt()
    M.stop_all()
    WEB.shutdown()


def main():
    global WEB
    url = "http://127.0.0.1:%d/" % UI_PORT
    show = "--khong-mo-trinh-duyet" not in sys.argv
    if REPO is None:
        print("\n  Không tìm thấy thư mục đồ án.\n  Thư mục demo_track_b và file MO_DEMO.bat phải nằm trong thư mục đồ án.")
        return 1
    if rpc("GET", UI_PORT, "/api/ping", timeout=1)[1] == {"demo": "track-b"}:
        print("\n  Trang demo đang mở sẵn rồi. Mở lại trên trình duyệt: " + url)
        if show:
            webbrowser.open(url)
        return 0
    try:
        WEB = ThreadingHTTPServer(("127.0.0.1", UI_PORT), Web)
    except OSError:
        print("\n  Cổng %d đang bị %s chiếm. Hãy đóng chương trình đó rồi mở lại." % (UI_PORT, port_owner(UI_PORT)))
        return 1
    WEB.daemon_threads = True
    print("\n  DEMO TRACK B ĐANG CHẠY\n\n  Địa chỉ:   %s\n  Đồ án:     %s\n\n  Giữ cửa sổ này mở trong lúc demo. Đóng cửa sổ này là tắt demo và cả 3 server." % (url, REPO))
    BOSS.run("prep", BOSS.prepare)
    if show:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()
    try:
        WEB.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        M.stop_all()
    return 0


if __name__ == "__main__":
    sys.modules["may_chu"] = sys.modules["__main__"]
    sys.exit(main())
