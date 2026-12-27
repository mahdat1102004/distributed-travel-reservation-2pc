# -*- coding: utf-8 -*-
"""Các tình huống demo. Mỗi bước gọi server thật qua đối tượng r (lớp Run trong may_chu.py)."""
import re
import time

START, WAIT, COMMIT, ABORT, DONE = "START_2PC", "WAIT", "GLOBAL_COMMIT", "GLOBAL_ABORT", "TX_COMPLETE"
TM = "coordinator/tp_monitor.py::"
REC = "coordinator/coord_recovery.py::"
WAL = "coordinator/coord_wal.py::"
RM = "resource_managers/rm_engine.py::ResourceManager."
CLI = "client_chaos/rpc_client.py::"
S1, S2, S3 = "Student 1", "Student 2", "Student 3"

NHOM = [
    dict(id="40", diem="40%", ten="Giao thức 2PC và máy trạng thái", goc="2PC Protocol & State Machines"),
    dict(id="30", diem="30%", ten="Ghi sổ trước lên đĩa", goc="Stable Storage Write-Ahead Logging"),
    dict(id="20", diem="20%", ten="Gây lỗi và phục hồi từ sổ", goc="Failure Injection & Log Recovery Test"),
    dict(id="10", diem="10%", ten="Báo cáo và tài liệu", goc="Design Report & Documentation"),
]

# Từng câu của đề bài và tình huống chứng minh
YEU_CAU = [
    dict(ai="Mục tiêu", goc="Either both reservations commit, or both abort.",
         nghia="Vé và phòng: hoặc được cả hai, hoặc không bên nào.", ids=["a1", "a2", "b1", "b4"]),
    dict(ai=S1, goc="exposing BEGIN_TRANSACTION, END_TRANSACTION, and ABORT_TRANSACTION primitives",
         nghia="Có ba lệnh BEGIN, END, ABORT.", ids=["b1", "b2", "a4"]),
    dict(ai=S1, goc="Executes the Two-Phase Commit protocol (VOTE_REQUEST → GLOBAL_COMMIT or GLOBAL_ABORT)",
         nghia="Chạy 2PC: hỏi phiếu, rồi quyết định chung.", ids=["b1", "b4", "b5", "a1"]),
    dict(ai=S1, goc="maintains a write-ahead recovery log on disk",
         nghia="Ghi sổ trên đĩa trước khi báo cho ai.", ids=["b7", "b8", "b9", "b13", "b14"]),
    dict(ai=S2, goc="two independent stateful database servers",
         nghia="Hai server giữ kho riêng, độc lập nhau.", ids=["a1", "a7"]),
    dict(ai=S2, goc="local concurrency locks, tentative writes, and rollback recovery",
         nghia="Có khóa, ghi tạm và hoàn tác.", ids=["a2", "a3"]),
    dict(ai=S2, goc="Responds to coordinator prepare/commit/abort phases",
         nghia="Trả lời đúng ba lệnh của Coordinator.", ids=["a1", "a2"]),
    dict(ai=S2, goc="recovers cleanly if restarted after a crash",
         nghia="Chết rồi bật lại vẫn phục hồi sạch.", ids=["a8", "a12", "a13"]),
    dict(ai=S3, goc="submits concurrent booking requests",
         nghia="Gửi nhiều yêu cầu đặt chỗ cùng lúc.", ids=["a5"]),
    dict(ai=S3, goc="handles idempotency tokens (preventing double-charging on retries)",
         nghia="Gửi lại không bị trừ tiền hai lần.", ids=["a6", "b3"]),
    dict(ai=S3, goc="a fault-injection utility to simulate network timeouts or participant crashes mid-transaction",
         nghia="Công cụ gây lỗi: mạng chậm, server chết giữa chừng.", ids=["a11", "a12", "a13", "a17"]),
]

TINH_HUONG = []


def M():
    """Bộ điều khiển ba server thật."""
    import may_chu
    return may_chu.M


def T(id, nhom, ten, y, ket, *buoc, sao=False, ai=(S1,), code=(), trich=None):
    TINH_HUONG.append(dict(id=id, tab="s1" if id[0] == "b" else "all", nhom=nhom, ten=ten, y=y, ket=ket,
                           sao=sao, ai=list(ai), code=list(code), trich=trich, buoc=list(buoc),
                           quahan=id in ("b5", "a11")))      # hai tình huống cố ý để quá hạn chờ


def B(ten, fn, *noi):
    """Một bước: tên trên nút, việc làm thật, lời nói gợi ý (chuỗi, hoặc cặp người nói + chuỗi)."""
    return dict(ten=ten, fn=fn, noi=[n if isinstance(n, tuple) else (S1, n) for n in noi])


# ====================================================================== các bước dùng chung
def begin(r):
    a = r.call("Khách An gửi BEGIN", "/begin_transaction", r.trip())
    r.log("Sổ của Coordinator trên đĩa")
    r.check("An nhận được mã giao dịch, trạng thái đang xử lý", a.code == 200 and a.status == "IN_PROGRESS", a.status)
    r.check_log(START)
    r.check("Chưa hỏi Airline hay Hotel", not r.has("VOTE_REQUEST"), "không có dòng VOTE_REQUEST nào")
    r.stock(VN123=10, REX_101=5)


def pha1(r, path, body, tool=False):
    """Gửi yêu cầu khi Hotel trả lời chậm, chụp lại đúng khoảnh khắc giữa pha 1."""
    r.fault("HOTEL", "Cho Hotel trả lời chậm 3,5 giây để kịp nhìn thấy pha 1", tool=tool, delay_ms=3500)
    bg = r.v["bg"] = r.call("Khách An gửi " + ("END" if "end" in path else "yêu cầu đặt chỗ"), path, body, bg=True)

    def airline_ready():
        tx = M().focus()
        if tx and tx in (M().state("AIRLINE") or {}).get("tentative", {}):
            r.tx = tx
            return True
    r.until(airline_ready, "Airline giữ ghế")
    r.fault("HOTEL", "", delay_ms=0)
    r.snap("Ảnh chụp thật ở giữa pha 1: Airline đã trả lời, Hotel chưa")
    r.check_log(START, WAIT)
    a = r.out[-2]["view"]["rm"]["AIRLINE"]["items"]["VN123"]
    r.check("Airline đã khóa ghế và ghi tạm 10 → 9, nhưng kho thật vẫn là 10",
            a["n"] == 10 and a["temp"] == [10, 9] and a["lock"], "kho %s, ghi tạm %s" % (a["n"], a["temp"]))


def end1(r):
    pha1(r, "/end_transaction", {"tx_id": r.tx})


def end2(r):
    r.reply("Kết quả An nhận được", r.v["bg"])
    r.complete()
    r.since = r.v.get("moc", 0)
    r.line(r"Recv VOTE_COMMIT from all -> Log GLOBAL_COMMIT", "Đủ hai phiếu đồng ý, ghi quyết định vào sổ trước.")
    r.line(r"Multicast GLOBAL_COMMIT", "Ghi xong rồi mới báo hai bên.")
    r.line(r"Committed Cleanly", "Hai bên đều xác nhận làm xong.")
    r.log("Sổ của Coordinator, đủ một giao dịch")
    r.check("An được báo COMMITTED", r.v["bg"].status == "COMMITTED", r.v["bg"].status)
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4, note="Hai bên cùng trừ.")


def moc(fn):
    """Nhớ vị trí màn hình server lúc bắt đầu, để bước sau chỉ ra được dòng in từ bước này."""
    def inner(r):
        r.v["moc"] = r.since
        fn(r)
    return inner


def abort_som(r):
    a = r.call("An gửi BEGIN", "/begin_transaction", r.trip())
    r.v["huy"] = a.tx
    b = r.call("An đổi ý, gửi ABORT", "/abort_transaction", {"tx_id": a.tx})
    r.complete()
    r.line(r"Recv ABORT_TRANSACTION -> Log GLOBAL_ABORT", "Quyết định hủy cũng được ghi vào sổ trước khi báo đi.")
    r.log("Sổ của Coordinator")
    r.check("Giao dịch đã hủy", b.status == "ABORTED", b.status)
    r.check_log(START, ABORT, DONE)
    r.stock(VN123=10, REX_101=5)


def abort_muon(r):
    a = r.call("An đặt chỗ thành công", "/book", r.trip())
    r.v["xong"] = a.tx
    b = r.call("An gửi ABORT sau khi đã commit", "/abort_transaction", {"tx_id": a.tx})
    r.check("Đặt chỗ thành công", a.status == "COMMITTED", a.status)
    r.check("Hệ thống từ chối hủy: HTTP 409, Commit is irreversible",
            b.code == 409 and "irreversible" in str(b.body.get("detail")), "HTTP %s, %s" % (b.code, b.body.get("detail")))
    r.stock(VN123=9, REX_101=4, note="Vẫn giữ kết quả đã commit.")


def goi_thua(r):
    x, h = {"tx_id": r.v["xong"]}, {"tx_id": r.v["huy"]}
    a = r.call("Gửi END lần nữa cho giao dịch đã commit", "/end_transaction", x)
    b = r.call("Gửi ABORT lần nữa cho giao dịch đã hủy", "/abort_transaction", h)
    c = r.call("Gửi END cho giao dịch đã hủy", "/end_transaction", h)
    d = r.call("Gửi END với mã không có thật", "/end_transaction", {"tx_id": "Tx_la"})
    r.check("Đã commit thì mãi là COMMITTED", a.status == "COMMITTED", a.status)
    r.check("Đã hủy thì mãi là ABORTED", b.status == c.status == "ABORTED", "%s, %s" % (b.status, c.status))
    r.check("Mã lạ bị từ chối: HTTP 404", d.code == 404, "HTTP %s" % d.code)
    r.stock(VN123=9, REX_101=4, note="Gọi thừa không trừ thêm.")


def book1(r):
    t = r.v["trip"] = r.trip()
    a = r.v["a"] = r.call("Khách An gửi một yêu cầu duy nhất", "/book", t)
    r.complete()
    r.log("Sổ của Coordinator")
    r.check("Đặt chỗ thành công", a.status == "COMMITTED", a.status)
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4)


def gui_lai(r):
    b = r.call("An không thấy trả lời, bấm lại lần nữa (cùng token)", "/book", r.v["trip"])
    r.check("Cùng một mã giao dịch, không tạo giao dịch mới", b.tx == r.v["a"].tx, "%s…" % str(b.tx)[:11])
    r.check("Server không chạy lại 2PC", not r.has("VOTE_REQUEST"), "không có dòng VOTE_REQUEST mới")
    r.stock(VN123=9, REX_101=4, note="Chỉ bị trừ một lần.")


def token_khac(r):
    b = r.call("Dùng lại token cũ cho một chuyến khác", "/book", dict(r.v["trip"], hotel_id="SOLD_OUT_999"))
    r.check("Bị từ chối: HTTP 409", b.code == 409, "HTTP %s, %s" % (b.code, b.body.get("detail")))
    c = r.call("Đặt 0 ghế", "/book", r.trip(fq=0))
    r.check("Yêu cầu sai bị chặn ngay ở cửa: HTTP 422", c.code == 422, "HTTP %s" % c.code)
    r.stock(VN123=9, REX_101=4)


# ---------------------------------------------------------------- khóa và mẫu in ra của slide 54
def khoa_truoc(r):
    r.reset(RECOVERY_POLL_INTERVAL="600")
    r.add(k="text", text="Riêng tình huống này, Hotel được cấu hình để lâu mới tự hỏi lại Coordinator. "
                         "Nhờ vậy cái khóa đứng yên cho thầy cô nhìn.")
    a = r.call("Một giao dịch khác giữ phòng REX_101 trước", "/prepare",
               {"tx_id": "Tx_khach_khac", "resource_id": "REX_101", "quantity": 1}, target="HOTEL", keep=False)
    r.snap("Phòng REX_101 đang bị khóa")
    r.check("Hotel đã khóa phòng cho giao dịch kia", a.body.get("vote") == "VOTE_COMMIT", a.body.get("vote"))


MAU = [
    ("[COORD] Tx 101 Started -> Log START_2PC", r"^\[COORD\] \S+ Started -> Log START_2PC"),
    ("[COORD] Multicast VOTE_REQUEST", r"^\[COORD\] Multicast VOTE_REQUEST"),
    ("[P1] Log VOTE_COMMIT -> Reply VOTE_COMMIT", r"^\[AIRLINE\] Log VOTE_COMMIT -> Reply VOTE_COMMIT"),
    ("[P3] Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT", r"^\[HOTEL\] Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT"),
    ("[COORD] Recv VOTE_ABORT -> Log GLOBAL_ABORT", r"^\[COORD\] Recv VOTE_ABORT -> Log GLOBAL_ABORT"),
    ("[COORD] Multicast GLOBAL_ABORT", r"^\[COORD\] Multicast GLOBAL_ABORT"),
    ("[P1] Recv GLOBAL_ABORT -> Rollback -> Reply ACK", r"^\[AIRLINE\] Recv GLOBAL_ABORT -> Rollback -> .*Reply ACK"),
    ("[SYSTEM] Tx 101 Aborted Cleanly.", r"^\[SYSTEM\] \S+ Aborted Cleanly\."),
]


def khoa_sau(r):
    r.fault("HOTEL", "Cho Hotel chậm 0,8 giây để hai phiếu về lần lượt, dễ đọc", delay_ms=800)
    a = r.call("Khách An đặt đúng phòng đó", "/book", r.trip())
    r.complete()
    r.fault("HOTEL", "", delay_ms=0)
    rows, last, order = [], 0, True
    for slide, pattern in MAU:
        hit = r.has(pattern)
        rows.append(dict(slide=slide, real=hit["line"] if hit else None))
        order = order and bool(hit) and hit["i"] > last
        last = hit["i"] if hit else last
    r.add(k="cmp", rows=rows)
    r.check("Đủ mọi dòng mẫu của slide 54 và đúng thứ tự", order, "%d/%d dòng" % (sum(bool(x["real"]) for x in rows), len(rows)))
    r.check("An được báo ABORTED, lý do Lock Conflict", a.status == "ABORTED" and "Lock Conflict" in str(a.body.get("message")),
            a.body.get("message"))
    r.check_log(START, WAIT, ABORT, DONE)


def khoa_nha(r):
    r.call("Giao dịch kia bỏ, trả lại phòng", "/abort", {"tx_id": "Tx_khach_khac"}, target="HOTEL", keep=False)
    a = r.call("An đặt lại (yêu cầu mới)", "/book", r.trip())
    r.complete()
    r.check("Khóa đã mở nên An đặt được", a.status == "COMMITTED", a.status)
    r.stock(VN123=9, REX_101=4)


def het_phong(r):
    a = r.call("An chọn khách sạn đã hết phòng", "/book", r.trip(hotel="SOLD_OUT_999"))
    r.complete()
    r.line(r"HOTEL\] Insufficient inventory", "Lý do khác: kho không đủ.")
    r.check("Cũng hủy cả hai", a.status == "ABORTED", a.body.get("message"))
    r.check_log(START, WAIT, ABORT, DONE)
    r.stock(VN123=9, SOLD_OUT_999=0, note="Ghế đã giữ được trả lại.")


# ---------------------------------------------------------------- quá hạn chờ
def qua_han1(r, tool=False):
    r.fault("HOTEL", "Làm Hotel chậm 6 giây, quá hạn chờ 5 giây của Coordinator", tool=tool, delay_ms=6000)
    bg = r.v["bg"] = r.call("Khách An đặt chỗ", "/book", r.trip(), bg=True)
    time.sleep(1.2)
    r.fault("HOTEL", "", delay_ms=0)
    bg.wait()
    r.tx = bg.tx
    r.line(r"Vote timeout -> Log GLOBAL_ABORT", "Hết 5 giây, Coordinator tự quyết định hủy.")
    r.check("Coordinator chờ đủ 5 giây rồi mới hủy", bg.status == "ABORTED" and 4900 <= (bg.e["ms"] or 0) < 7500,
            ("%s sau %.1f giây" % (bg.status, (bg.e["ms"] or 0) / 1000)).replace(".", ","))


def qua_han2(r):
    r.complete()
    time.sleep(1.3)
    r.log("Sổ của Coordinator")
    r.log("Sổ của Hotel", "HOTEL")
    r.check_log(START, WAIT, ABORT, DONE)
    r.check("Hotel không còn giữ phòng, dù câu hỏi phiếu đến muộn", "VOTE_COMMIT" not in r_types(r, "HOTEL")
            or r_types(r, "HOTEL")[-1] == ABORT, " → ".join(r_types(r, "HOTEL")))
    r.stock(VN123=10, REX_101=5)


def r_types(r, name, tx=None):
    return M().types(name, tx or r.tx)


# ---------------------------------------------------------------- nhiều khách
def dem(out):
    text = next((x for x in out if "TỔNG KẾT" in x), "")
    return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", text)}


def nam_khach(r):
    out = dem(r.tool("5 khách cùng đặt VJ456, chuyến chỉ còn 1 ghế", "client_chaos.rpc_client", "--n", "5",
                     "--flight", "VJ456", "--hotel", "REX_101", "--timeout", "10"))
    r.check("Đúng 1 khách được, 4 khách bị hủy", out == {"COMMITTED": 1, "ABORTED": 4}, out)
    r.stock(VJ456=0, REX_101=4, note="Ghế không âm, 4 khách thua không giữ phòng nào.")


def muoi_khach(r):
    r.reset()
    out = dem(r.tool("10 khách cùng đặt, còn 10 ghế nhưng chỉ có 5 phòng", "client_chaos.rpc_client", "--n", "10",
                     "--flight", "VN123", "--hotel", "REX_101", "--timeout", "10"))
    r.check("Đúng 5 khách được, 5 khách bị hủy", out == {"COMMITTED": 5, "ABORTED": 5}, out)
    r.stock(VN123=5, REX_101=0, note="Ghế của 5 khách bị hủy đã được trả lại.")


# ---------------------------------------------------------------- sổ
def theo_gio(r):
    at = r.timeline("Ghép ba cuốn sổ trên đĩa theo giờ ghi thật")
    c = lambda who, what: at.get((who, what), 0)
    votes = [c("AIRLINE", "VOTE_COMMIT"), c("HOTEL", "VOTE_COMMIT")]
    ok = all(at.get(k) for k in [("COORD", x) for x in (START, WAIT, COMMIT, DONE)]
             + [(n, x) for n in ("AIRLINE", "HOTEL") for x in ("VOTE_COMMIT", COMMIT)])
    r.check("Ghi WAIT trước, rồi mới có phiếu", ok and c("COORD", WAIT) <= min(votes), "đúng thứ tự" if ok else "thiếu dòng")
    r.check("Đủ hai phiếu trên đĩa, rồi Coordinator mới ghi GLOBAL_COMMIT", ok and max(votes) <= c("COORD", COMMIT),
            ("cách nhau %.1f ms" % ((c("COORD", COMMIT) - max(votes)) * 1000)).replace(".", ","))
    first = min(c("AIRLINE", COMMIT), c("HOTEL", COMMIT))
    r.check("Coordinator ghi quyết định trước, hai bên mới nhận được", ok and c("COORD", COMMIT) <= first,
            ("sớm hơn %.1f ms" % ((first - c("COORD", COMMIT)) * 1000)).replace(".", ","))


def xem_file(r):
    r.raw("Nguyên văn file sổ của Coordinator", n=4)
    r.add(k="text", text="Trong file, Coordinator ghi giờ quốc tế (+00:00). Giờ Việt Nam là cộng thêm 7 tiếng.")
    r.kill("COORD", why="Tắt ngang Coordinator")
    r.raw("Coordinator đã chết, file vẫn còn trên đĩa", n=1)
    n = len(r_types(r, "COORD"))
    r.check("Sổ còn nguyên 4 dòng sau khi server chết", n == 4, "%d dòng" % n)
    r.start("COORD")


def rach1(r):
    a = r.v["a"] = r.call("An đặt chỗ thành công", "/book", r.v.setdefault("trip", r.trip()))
    r.complete()
    r.kill("COORD", why="Mất điện: Coordinator tắt ngang")
    p = path(r, "COORD")
    with p.open("ab") as f:
        f.write(b'{"lsn": 5, "ts": "2026-12-27T')
    r.add(k="act", icon="edit", title="Để lại nửa dòng chữ ở cuối sổ, như khi mất điện lúc đang ghi", detail=str(p))
    r.raw("File sổ lúc này", n=2)
    r.check("Đặt chỗ trước đó thành công", a.status == "COMMITTED", a.status)


def rach2(r):
    r.start("COORD")
    r.raw("File sổ sau khi bật lại", n=2)
    r.check("Nửa dòng rác đã được bỏ, 4 dòng thật còn nguyên", len(all_types(r, "COORD")) == 4, "%d dòng" % len(all_types(r, "COORD")))
    b = r.call("An hỏi lại bằng token cũ", "/book", r.v["trip"])
    r.check("Vẫn nhớ kết quả cũ", b.tx == r.v["a"].tx and b.status == "COMMITTED", b.status)
    c = r.call("Khách Bình đặt chỗ mới", "/book", r.trip(token="Binh-1"))
    r.complete()
    r.check("Hệ thống chạy tiếp bình thường", c.status == "COMMITTED", c.status)
    r.stock(VN123=8, REX_101=3)


def path(r, name):
    return M().path(name)


def all_types(r, name):
    return [x["type"] for x in M().rows(name)]


def cat1(r):
    r.v["trip"] = r.trip()
    r.fault("COORD", "Cho Coordinator chết ngay sau khi ghi quyết định, chưa kịp báo ai", crash_after_decision_log=True)
    r.call("An đặt chỗ", "/book", r.v["trip"])
    r.dead("COORD")
    focus(r)
    p = path(r, "COORD")
    raw = p.read_bytes()
    p.write_bytes(raw[:-40])
    r.add(k="act", icon="edit", title="Đĩa hỏng: cắt mất 40 ký tự cuối của dòng quyết định", detail=str(p))
    r.raw("Dòng quyết định GLOBAL_COMMIT bị cụt", n=1)
    r.snap("Airline và Hotel vẫn giữ chỗ, chờ quyết định")
    r.check("Dòng cuối của sổ không đọc được nữa", all_types(r, "COORD")[-1] == "(dòng hỏng)", all_types(r, "COORD")[-1])


def cat2(r):
    r.start("COORD")
    r.line(r"Multicast GLOBAL_COMMIT", "Coordinator đã đọc lại được quyết định và gửi đi.")
    r.complete()
    r.log("Sổ sau khi được chép bù từ bản sao coord_wal.last")
    r.check_log(START, WAIT, COMMIT, DONE)
    b = r.call("An gửi lại cùng token", "/book", r.v["trip"])
    r.check("Quyết định commit không bị mất", b.status == "COMMITTED", b.status)
    r.stock(VN123=9, REX_101=4)


def giua1(r):
    r.v["trip"] = r.trip()
    r.call("An đặt chỗ thành công", "/book", r.v["trip"])
    r.complete()
    r.kill("COORD")
    p = path(r, "COORD")
    raw = r.v["raw"] = p.read_bytes()
    second = raw.index(b"\n") + 1
    p.write_bytes(raw[:second] + b"#" + raw[second + 1:])
    r.add(k="act", icon="edit", title="Sửa hỏng một ký tự ở dòng số 2, giữa cuốn sổ", detail=str(p))
    err = r.start_refused("COORD")
    r.add(k="line", src="COORD", line=err or "(không có dòng lỗi)", t="", cap="Lý do Coordinator từ chối chạy.")
    r.check("Coordinator không chạy với cuốn sổ sai", "Corrupt interior WAL" in err, err)


def giua2(r):
    path(r, "COORD").write_bytes(r.v["raw"])
    r.add(k="act", icon="edit", title="Khôi phục file sổ đúng từ bản sao lưu", detail=str(path(r, "COORD")))
    r.start("COORD")
    b = r.call("An hỏi lại bằng token cũ", "/book", r.v["trip"])
    r.check("Sổ đúng thì chạy lại được, kết quả cũ còn nguyên", b.status == "COMMITTED", b.status)
    r.stock(VN123=9, REX_101=4)


def nho1(r):
    book1(r)
    r.kill("COORD")


def nho2(r):
    r.start("COORD")
    gui_lai(r)


# ---------------------------------------------------------------- Coordinator chết
def focus(r):
    r.tx = M().focus()


def chet_begin1(r):
    r.call("An gửi BEGIN", "/begin_transaction", r.trip())
    r.kill("COORD")
    r.log("Sổ trên đĩa lúc Coordinator đã chết")
    r.check_log(START)


def chet_begin2(r):
    r.start("COORD")
    r.complete()
    r.line(r"Recovery: no decision in WAL -> Log GLOBAL_ABORT", "Sổ chưa có quyết định, nên chọn hủy.")
    a = r.call("An hỏi kết quả giao dịch", "/transactions/" + r.tx)
    r.log("Sổ sau khi phục hồi")
    r.check("Giao dịch đã được hủy dứt khoát", a.status == "ABORTED", a.status)
    r.check_log(START, ABORT, DONE)
    r.stock(VN123=10, REX_101=5)


def wait1(r, tool=False):
    r.v["trip"] = r.trip()
    r.fault("COORD", "Cho Coordinator chết khi vừa đủ hai phiếu, chưa kịp ghi quyết định", tool=tool,
            crash_after_votes_collected=True)
    a = r.call("Khách An đặt chỗ", "/book", r.v["trip"])
    r.dead("COORD")
    focus(r)
    r.log("Sổ của Coordinator trên đĩa")
    r.check("An không nhận được trả lời nào", a.code is None, "mất kết nối")
    r.check_log(START, WAIT)


def wait2(r):
    time.sleep(2.2)
    r.snap("Hơn 2 giây sau, hai bên vẫn khóa chỗ")
    v = r.out[-1]["view"]["rm"]
    r.check("Airline và Hotel vẫn phải giữ khóa", bool(v["AIRLINE"]["items"]["VN123"]["lock"] and v["HOTEL"]["items"]["REX_101"]["lock"]),
            "VN123 và REX_101 đang khóa")
    r.check("Không bên nào tự ý commit hay hủy", r_types(r, "AIRLINE") == r_types(r, "HOTEL") == ["VOTE_COMMIT"], "cả hai dừng ở READY")


def wait3(r):
    r.start("COORD")
    r.complete()
    r.line(r"Recovery: no decision in WAL -> Log GLOBAL_ABORT", "Đọc sổ, không thấy quyết định, nên hủy.")
    r.line(r"HOTEL\] Recv GLOBAL_ABORT", "Hotel mở khóa. Airline cũng vậy.")
    b = r.call("An gửi lại cùng token", "/book", r.v["trip"])
    r.log("Sổ sau khi phục hồi")
    r.check("An nhận câu trả lời dứt khoát", b.status == "ABORTED" and b.tx == r.tx, b.status)
    r.check_log(START, WAIT, ABORT, DONE)
    r.stock(VN123=10, REX_101=5, note="Hết khóa, không bên nào bị trừ.")


def quyet1(r, tool=False):
    r.v["trip"] = r.trip()
    r.fault("COORD", "Cho Coordinator chết ngay sau khi ghi quyết định, chưa kịp báo ai", tool=tool,
            crash_after_decision_log=True)
    a = r.call("Khách An đặt chỗ", "/book", r.v["trip"])
    r.dead("COORD")
    focus(r)
    r.log("Sổ của Coordinator trên đĩa")
    r.snap("Hai bên chưa biết gì về quyết định")
    r.check("An không nhận được trả lời nào", a.code is None, "mất kết nối")
    r.check_log(START, WAIT, COMMIT)
    r.check("Đã ghi quyết định nhưng chưa ai nhận được", r_types(r, "AIRLINE") == r_types(r, "HOTEL") == ["VOTE_COMMIT"],
            "cả hai dừng ở READY")


def quyet2(r):
    r.start("COORD")
    r.complete()
    r.line(r"Multicast GLOBAL_COMMIT", "Gửi lại đúng quyết định trong sổ, không hỏi phiếu lại.")
    b = r.call("An gửi lại cùng token", "/book", r.v["trip"])
    r.log("Sổ sau khi phục hồi")
    r.check("Không hỏi phiếu lần hai", not r.has("Multicast VOTE_REQUEST"), "không có VOTE_REQUEST mới")
    r.check("An nhận COMMITTED", b.status == "COMMITTED" and b.tx == r.tx, b.status)
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4, note="Trừ đúng một lần.")


# ---------------------------------------------------------------- Hotel chết
def truoc_phieu1(r, tool=False):
    r.fault("HOTEL", "Cho Hotel chết khi vừa nhận câu hỏi, chưa bỏ phiếu", tool=tool, crash_before_vote=True)
    a = r.call("Khách An đặt chỗ", "/book", r.trip())
    r.dead("HOTEL")
    r.until(lambda: r_types(r, "AIRLINE")[-1:] == [ABORT] or not r_types(r, "AIRLINE"), "Airline nhả ghế")
    r.line(r"No valid vote from HOTEL", "Không có phiếu thì coi như không đồng ý.")
    r.log("Sổ của Coordinator")
    r.check("Hủy cả hai", a.status == "ABORTED", a.body.get("message"))
    r.check_log(START, WAIT, ABORT)
    r.stock(VN123=10, REX_101=5)


def truoc_phieu2(r):
    r.start("HOTEL")
    r.complete()
    r.line(r"Recv ACK from HOTEL", "Coordinator vẫn gửi lại lệnh hủy, tới khi Hotel xác nhận.")
    r.check_log(START, WAIT, ABORT, DONE)
    b = r.call("Khách Bình đặt chỗ sau khi Hotel sống lại", "/book", r.trip(token="Binh-1"))
    r.complete()
    r.check("Hệ thống chạy lại bình thường", b.status == "COMMITTED", b.status)
    r.stock(VN123=9, REX_101=4)


def sau_phieu1(r):
    r.fault("AIRLINE", "Cho Airline chậm 1,5 giây, để Hotel chắc chắn chết trước khi có quyết định", delay_ms=1500)
    r.fault("HOTEL", "Cho Hotel chết ngay sau khi gửi phiếu đồng ý", crash_after_vote_reply=True)
    bg = r.call("Khách An đặt chỗ", "/book", r.trip(), bg=True)
    r.dead("HOTEL")
    r.fault("AIRLINE", "", delay_ms=0)
    bg.wait()
    r.tx = bg.tx
    r.until(lambda: COMMIT in r_types(r, "AIRLINE"), "Airline trừ ghế")
    r.log("Sổ của Coordinator")
    r.snap("Airline đã trừ, Hotel đang chết")
    r.check("Đủ hai phiếu nên quyết định là commit", bg.status == "COMMITTED", bg.status)
    r.check("Chưa đóng sổ: thiếu TX_COMPLETE vì Hotel chưa xác nhận", r_types(r, "COORD") == [START, WAIT, COMMIT],
            " → ".join(r_types(r, "COORD")))


def sau_phieu2(r):
    r.line(r"hotel retry", "Coordinator gửi lại mỗi giây, không bỏ cuộc.", timeout=6)
    r.start("HOTEL")
    r.complete()
    r.log("Sổ của Hotel", "HOTEL")
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4, note="Hotel sống lại và làm nốt phần của mình.")


def mat_ack(r, tool=False):
    r.fault("AIRLINE", "Cho Airline chậm 1,5 giây để kịp gài lỗi vào đúng thư xác nhận", delay_ms=1500)
    bg = r.call("Khách An đặt chỗ", "/book", r.trip(), bg=True)
    r.until(lambda: len(M().state("HOTEL")["tentative"]) == 1, "Hotel bỏ phiếu")
    r.fault("HOTEL", "Hotel sẽ làm xong việc, nhưng thư xác nhận bị mất trên đường", drop_response=True)
    r.fault("AIRLINE", "", delay_ms=0)
    bg.wait()
    r.tx = bg.tx
    r.complete()
    r.line(r"hotel /commit invalid ACK HTTP 504", "Thư xác nhận lần 1 bị mất.")
    r.line(r"Recv ACK from HOTEL", "Gửi lại lần 2 thì nhận được.")
    r.log("Sổ của Hotel", "HOTEL")
    r.check("Đặt chỗ thành công", bg.status == "COMMITTED", bg.status)
    r.check("Hotel nhận GLOBAL_COMMIT hai lần nhưng chỉ ghi một lần", r_types(r, "HOTEL") == ["VOTE_COMMIT", COMMIT],
            " → ".join(r_types(r, "HOTEL")))
    r.stock(VN123=9, REX_101=4, note="Không trừ hai lần.")


def giao_dich_la(r):
    a = r.call("Hỏi về một giao dịch mà sổ không có", "/transaction_status/Tx_khong_co_trong_so")
    r.log("Câu trả lời cũng được ghi vào sổ", tx="Tx_khong_co_trong_so")
    r.check("Trả lời an toàn là hủy", a.body.get("decision") == ABORT, a.body.get("decision"))


def vo_chu(r):
    r.call("Airline bị một giao dịch vô chủ giữ mất ghế VN123", "/prepare",
           {"tx_id": "Tx_vo_chu", "resource_id": "VN123", "quantity": 1}, target="AIRLINE", keep=False)
    r.quiet()
    r.line(r"Unknown transaction -> Log GLOBAL_ABORT \(presumed\) \(Tx_vo_chu\)", "Airline tự hỏi, Coordinator trả lời hủy.")
    r.line(r"AIRLINE\] Recv GLOBAL_ABORT -> Rollback", "Airline mở khóa, không cần ai sửa tay.")
    b = r.call("Khách An đặt chính ghế đó", "/book", r.trip())
    r.complete()
    r.check("Ghế không bị giữ vô thời hạn", b.status == "COMMITTED", b.status)
    r.stock(VN123=9, REX_101=4)


# ====================================================================== TAB RIÊNG CỦA STUDENT 1
T("b1", "40", "BEGIN rồi END: đi hết hai pha",
  "BEGIN mở giao dịch. END chạy 2PC: hỏi phiếu cả hai bên, rồi ra một quyết định chung.",
  "Một giao dịch đi đủ START_2PC → WAIT → GLOBAL_COMMIT → TX_COMPLETE, và hai kho cùng trừ.",
  B("BEGIN: mở giao dịch", begin,
    "Đề bài yêu cầu Coordinator có ba lệnh: BEGIN, END và ABORT. Em bắt đầu bằng BEGIN.",
    "BEGIN cấp mã giao dịch và ghi START_2PC vào sổ. Nó chưa hỏi Airline hay Hotel, nên kho chưa đổi."),
  B("END, pha 1: hỏi phiếu cả hai bên", moc(end1),
    "Em cho Hotel trả lời chậm để thầy cô nhìn được khoảnh khắc ở giữa. Bây giờ An gửi END.",
    "Đây là pha một. Sổ đang ở WAIT, nghĩa là chờ phiếu. Airline đã đồng ý và khóa ghế. Hotel chưa trả lời nên Coordinator chưa được quyết."),
  B("Pha 2: ghi quyết định rồi mới báo", end2,
    "Đủ hai phiếu, Coordinator ghi GLOBAL_COMMIT vào sổ trước, rồi mới báo hai bên trừ kho. Đó là pha hai.",
    "Cuối cùng là TX_COMPLETE: hai bên đã xác nhận. Ghế từ 10 còn 9, phòng từ 5 còn 4."),
  sao=True, code=[TM + "Monitor.begin_transaction", TM + "Monitor.collect_votes", TM + "Monitor.finalize"],
  trich="exposing BEGIN_TRANSACTION, END_TRANSACTION, and ABORT_TRANSACTION primitives")

T("b2", "40", "ABORT: chưa chốt thì được, chốt rồi thì không",
  "Khách có thể đổi ý trước khi có quyết định. Đã commit thì không quay lại được.",
  "Mỗi giao dịch chỉ có một quyết định và quyết định đó không bao giờ đổi.",
  B("Hủy khi chưa gửi END", abort_som,
    "An mở giao dịch rồi đổi ý khi chưa gửi END.",
    "Giao dịch đã hủy, kho giữ nguyên. Trong sổ không có dòng WAIT, vì An hủy trước khi Coordinator đi hỏi phiếu."),
  B("Hủy sau khi đã commit", abort_muon,
    "Trường hợp ngược lại: đã commit rồi An mới đòi hủy. Hệ thống từ chối: Commit is irreversible."),
  B("Gọi thừa, gọi sai mã", goi_thua,
    "Gửi thừa END hay ABORT đều không làm kết quả thay đổi, kho không bị trừ thêm."),
  sao=True, code=[TM + "Monitor.abort_transaction", TM + "Monitor.end_transaction"],
  trich="exposing BEGIN_TRANSACTION, END_TRANSACTION, and ABORT_TRANSACTION primitives")

T("b3", "40", "Khách bấm hai lần, chỉ đặt một lần",
  "Mỗi lần đặt có một token chống trùng. Coordinator ghi token vào sổ cùng với giao dịch.",
  "Gửi lại cùng token luôn nhận đúng giao dịch cũ. Kho chỉ bị trừ một lần.",
  B("Đặt chỗ bằng một yêu cầu /book", book1,
    "Khi dùng thật, khách chỉ gửi một yêu cầu là book. Bên trong, Coordinator tự làm BEGIN rồi END."),
  B("Bấm lại lần nữa", gui_lai,
    "Mạng chập chờn, An không thấy trả lời nên bấm lần nữa, cùng một token. Cùng mã giao dịch, cùng kết quả, kho không đổi."),
  B("Dùng token cũ cho chuyến khác, và gửi yêu cầu sai", token_khac,
    "Token cũ mà nội dung khác thì không phải gửi lại, nên bị từ chối. Đặt 0 ghế thì bị chặn ngay từ cửa."),
  sao=True, code=[TM + "Monitor.begin_transaction", TM + "book"],
  trich="handles idempotency tokens (preventing double-charging on retries)")

T("b4", "40", "Một phiếu từ chối là hủy cả hai",
  "Hotel không giữ được phòng thì Airline cũng phải trả ghế. Dòng in ra được so với mẫu ở slide 54.",
  "Chỉ cần một VOTE_ABORT, Coordinator ra GLOBAL_ABORT cho cả hai bên. Dấu vết khớp mẫu của bài giảng.",
  B("Phòng đang bị giao dịch khác giữ", khoa_truoc,
    "Em cho một giao dịch khác giữ phòng REX_101 trước, để tạo ra đúng tình huống Lock Conflict trong slide 54."),
  B("An đặt phòng đó: so với mẫu slide 54", khoa_sau,
    "Bên trái là mẫu trong bài giảng, bên phải là dòng server của em vừa in ra. Airline đồng ý, Hotel từ chối, nên cả hai cùng hủy.",
    "Đồ án có hai bên tham gia nên không có dòng của P2."),
  B("Khóa mở, An đặt lại", khoa_nha, "Giao dịch kia bỏ, khóa mở ra, An đặt lại thì được."),
  B("Lý do khác: hết phòng", het_phong, "Lý do từ chối có thể khác, ví dụ hết phòng, nhưng cách xử lý như nhau: hủy cả hai."),
  sao=True, code=[TM + "Monitor.collect_votes", TM + "Monitor.abort_transaction"],
  trich="Either both reservations commit, or both abort.")

T("b5", "40", "Im lặng quá 5 giây thì hủy",
  "Hotel không chết, chỉ chậm. Từ bên ngoài không phân biệt được, nên Coordinator có hạn chờ.",
  "Coordinator không treo mãi. Quá hạn thì hủy, và câu trả lời đến muộn không lật được quyết định.",
  B("Hotel chậm 6 giây", qua_han1,
    "Coordinator chờ tối đa năm giây. Quá hạn mà chưa đủ phiếu thì hủy, để khách không phải chờ mãi."),
  B("Câu trả lời đến muộn", qua_han2,
    "Hotel tỉnh lại sau khi đã có quyết định hủy. Phòng không bị giữ, kho vẫn nguyên."),
  code=[TM + "Monitor.collect_votes"],
  trich="Executes the Two-Phase Commit protocol (VOTE_REQUEST → GLOBAL_COMMIT or GLOBAL_ABORT)")

T("b6", "40", "Nhiều khách giành chỗ cùng lúc",
  "Yêu cầu đụng cùng chuyến bay hoặc cùng khách sạn phải xếp hàng. Yêu cầu không đụng nhau vẫn chạy song song.",
  "Không bán quá số chỗ đang có, và không ai bị giữ lại chỗ khi đã thua.",
  B("5 khách, 1 ghế cuối", nam_khach,
    "Chuyến VJ456 chỉ còn đúng một ghế. Em cho năm khách đặt cùng lúc. Đúng một người được, ghế không âm."),
  B("10 khách, 5 phòng", muoi_khach,
    "Còn 10 ghế nhưng chỉ có 5 phòng. Đúng 5 khách được cả hai. Ghế của 5 khách kia được trả lại."),
  code=[TM + "Monitor.end_transaction"])

T("b7", "30", "Ghi sổ trước, gửi đi sau",
  "Mỗi dòng sổ có giờ ghi thật. Ghép ba cuốn sổ lại sẽ thấy Coordinator luôn ghi trước khi báo.",
  "Quyết định nằm trên đĩa trước khi bất kỳ bên nào nhận được nó.",
  B("Đặt một chuyến", book1, "Em đặt một chuyến bình thường, rồi mở ba cuốn sổ ra so giờ."),
  B("So giờ của ba cuốn sổ", theo_gio,
    "Coordinator ghi GLOBAL_COMMIT trước, Airline và Hotel mới nhận được sau đó. Đây là ý nghĩa của write-ahead: ghi trước, nói sau."),
  B("Mở file sổ, tắt ngang server, file vẫn còn", xem_file,
    "Đây là nguyên văn file sổ. Mỗi dòng được ép xuống đĩa bằng fsync, nên server chết thì sổ vẫn còn."),
  sao=True, code=[WAL + "CoordinatorWAL.append", REC + "Registry.decide", TM + "Monitor.finalize"],
  trich="maintains a write-ahead recovery log on disk")

T("b8", "30", "Mất điện đúng lúc đang ghi dở",
  "Dòng cuối chỉ ghi được một nửa. Dòng này chưa từng được dùng để ra quyết định.",
  "Coordinator bỏ nửa dòng rác, giữ nguyên các dòng thật và chạy tiếp.",
  B("Tạo ra một dòng ghi dở", rach1, "Máy sập giữa lúc đang ghi có thể để lại nửa dòng chữ. Em tạo ra đúng tình huống đó."),
  B("Bật lại Coordinator", rach2, "Bật lại, nửa dòng rác bị bỏ, các dòng thật còn nguyên. An hỏi lại vẫn nhận kết quả cũ."),
  code=[WAL + "CoordinatorWAL.__init__"], trich="maintains a write-ahead recovery log on disk")

T("b9", "30", "Dòng quyết định bị hỏng vẫn cứu được",
  "Khác tình huống trước: đây là dòng thật, đã ghi xong. Mất nó là mất quyết định commit.",
  "Coordinator giữ bản sao của dòng cuối, nên chép bù được và vẫn commit.",
  B("Cắt cụt dòng GLOBAL_COMMIT", cat1,
    "Coordinator đã ghi quyết định commit rồi chết. Em cắt mất phần đuôi của đúng dòng quyết định đó."),
  B("Bật lại Coordinator", cat2,
    "Coordinator có giữ bản sao của dòng cuối nên chép bù đủ, rồi gửi lại quyết định commit. Không mất gì cả."),
  sao=True, code=[WAL + "CoordinatorWAL.repair_tail", WAL + "CoordinatorWAL.save_last"],
  trich="maintains a write-ahead recovery log on disk")

T("b10", "30", "Sổ bị sửa ở giữa thì từ chối chạy",
  "Hỏng ở giữa sổ nghĩa là không còn tin được các quyết định phía sau.",
  "Thà dừng lại báo lỗi còn hơn đoán bừa rồi làm lệch hai kho.",
  B("Sửa hỏng dòng số 2 rồi bật lại", giua1,
    "Em sửa hỏng một ký tự ở giữa sổ. Coordinator phát hiện và từ chối khởi động, chỉ rõ vị trí bị hỏng."),
  B("Trả lại sổ đúng", giua2, "Khôi phục đúng file sổ thì Coordinator chạy lại bình thường."),
  code=[WAL + "CoordinatorWAL.__init__"])

T("b11", "30", "Chết sau khi xong việc, vẫn nhớ khách cũ",
  "Token chống trùng cũng nằm trong sổ, không chỉ nằm trong bộ nhớ.",
  "Bật lại rồi vẫn nhận ra yêu cầu cũ, không đặt thêm chuyến thứ hai.",
  B("Đặt xong rồi tắt ngang Coordinator", nho1, "An đặt thành công, sau đó Coordinator bị tắt ngang."),
  B("Bật lại, An gửi lại yêu cầu cũ", nho2, "Bật lại, Coordinator đọc sổ và vẫn nhớ token của An. Kho không bị trừ thêm."),
  code=[REC + "Registry.__init__", REC + "Registry.register"])

T("b12", "20", "Chết ngay sau BEGIN",
  "Sổ dừng ở START_2PC. Chưa hỏi phiếu, chưa có quyết định.",
  "Sổ chưa có quyết định thì phục hồi chọn hủy.",
  B("BEGIN rồi tắt ngang", chet_begin1, "Em tắt ngang Coordinator khi giao dịch mới bắt đầu."),
  B("Bật lại", chet_begin2, "Bật lại, nó tự dọn: giao dịch chưa có quyết định thì hủy."),
  code=[REC + "Registry.__init__"])

T("b13", "20", "Chết ở WAIT: hai bên bị kẹt",
  "Đủ hai phiếu đồng ý nhưng chưa kịp ghi quyết định. Đây là lúc nguy hiểm nhất của 2PC (slide 52).",
  "2PC bị blocking khi Coordinator chết ở WAIT. Bật lại, sổ không có quyết định nên hủy, và khóa được mở.",
  B("Gây sập ở WAIT", wait1,
    "Em làm Coordinator sập đúng lúc nguy hiểm nhất: đã nhận đủ hai phiếu đồng ý, nhưng chưa kịp ghi quyết định."),
  B("Hai bên bị kẹt (blocking)", wait2,
    "Airline và Hotel đã hứa thì không được tự ý bỏ, nên phải giữ khóa và chờ. Đây là blocking, điểm yếu nổi tiếng của two-phase commit."),
  B("Bật lại Coordinator", wait3,
    "Coordinator đọc sổ, không thấy quyết định, nên chọn hủy. Hai khóa được mở. An gửi lại và nhận câu trả lời dứt khoát."),
  sao=True, code=[REC + "Registry.__init__", REC + "Registry.decide"],
  trich="Coordinator crashes in WAIT state after participants vote COMMIT (slide 52)")

T("b14", "20", "Chết khi đã ghi quyết định, chưa báo ai",
  "Nhìn bên ngoài giống hệt tình huống trước. Chỉ khác một dòng trong sổ.",
  "Sổ đã có GLOBAL_COMMIT thì phục hồi phải làm tiếp cho xong, không được đổi ý.",
  B("Gây sập sau khi ghi", quyet1,
    "Lần này em cho sập chậm hơn một nhịp: trong sổ đã có GLOBAL_COMMIT, nhưng chưa báo cho ai."),
  B("Bật lại Coordinator", quyet2,
    "Bật lại, Coordinator gửi lại đúng quyết định trong sổ. Hai lần sập, hai kết quả khác nhau, chỉ vì một dòng trong sổ."),
  sao=True, code=[TM + "lifespan", TM + "Monitor.deliver", REC + "Registry.__init__"],
  trich="maintains a write-ahead recovery log on disk")

T("b15", "20", "Hotel chết trước khi bỏ phiếu",
  "Coordinator không nhận được phiếu và không đoán mò.",
  "Không có phiếu thì hủy. Lệnh hủy được gửi lại tới khi Hotel sống lại và xác nhận.",
  B("Gây sập Hotel", truoc_phieu1, "Hotel chết trước khi trả lời. Không có phiếu đồng ý thì Coordinator hủy, và báo Airline nhả ghế."),
  B("Bật lại Hotel", truoc_phieu2, "Hotel sống lại là nhận được lệnh hủy đang chờ, và sổ được đóng. Không ai phải sửa tay."),
  code=[TM + "Monitor.vote", TM + "Monitor.deliver"])

T("b16", "20", "Hotel chết sau khi đã đồng ý",
  "Đủ hai phiếu thì quyết định là commit, dù một bên đang chết.",
  "Coordinator gửi lại quyết định mỗi giây tới khi đủ xác nhận, rồi mới ghi TX_COMPLETE.",
  B("Hotel bỏ phiếu xong rồi chết", sau_phieu1,
    "Đủ hai phiếu đồng ý nên quyết định là commit. Nhưng sổ chưa có TX_COMPLETE, vì Hotel chưa xác nhận."),
  B("Coordinator gửi lại, Hotel sống dậy", sau_phieu2,
    "Hotel sống lại, nhận GLOBAL_COMMIT và trừ phòng. Bây giờ sổ mới có TX_COMPLETE."),
  sao=True, code=[TM + "Monitor.deliver", TM + "Monitor.acknowledge"])

T("b17", "20", "Thư xác nhận bị mất",
  "Hotel đã làm xong nhưng Coordinator không biết, nên phải gửi lại.",
  "Gửi lại quyết định là an toàn: Hotel nhận hai lần nhưng chỉ trừ một lần.",
  B("Làm mất thư xác nhận của Hotel", mat_ack,
    "Hotel đã trừ phòng nhưng lời xác nhận bị mất. Một giây sau Coordinator gửi lại, Hotel xác nhận lần nữa mà không trừ thêm."),
  code=[TM + "Monitor.deliver", TM + "Monitor.acknowledge"])

T("b18", "20", "Bị hỏi về giao dịch không có trong sổ",
  "Trong bài giảng gọi là presumed abort: không biết thì trả lời là hủy.",
  "Chỗ bị giữ bởi giao dịch vô chủ sẽ tự được nhả ra.",
  B("Hỏi thẳng Coordinator", giao_dich_la,
    "Sổ không có giao dịch này nên câu trả lời an toàn là hủy. Câu trả lời cũng được ghi vào sổ, để sau này không nói khác đi."),
  B("Airline tự hỏi và tự mở khóa", vo_chu,
    "Một giao dịch vô chủ giữ mất ghế. Airline hỏi Coordinator, biết giao dịch đó không có thật, và tự mở khóa."),
  code=[REC + "Registry.transaction_status"])


# ====================================================================== TAB CẢ TRACK B
def gioi_thieu(r):
    r.snap("Ba server độc lập, mỗi bên một tiến trình riêng")
    ids = [M().srv[n].proc.pid for n in ("COORD", "AIRLINE", "HOTEL")]
    r.check("Ba tiến trình khác nhau đang chạy thật", len(set(ids)) == 3, "PID " + ", ".join(map(str, ids)))
    r.check("Mỗi kho nằm trong thư mục riêng trên đĩa", path(r, "AIRLINE").parent != path(r, "HOTEL").parent,
            "%s  và  %s" % (path(r, "AIRLINE").parent.name, path(r, "HOTEL").parent.name))
    r.stock(VN123=10, VJ456=1, REX_101=5, SOLD_OUT_999=0)


def dat_cham(r):
    pha1(r, "/book", r.trip(), tool=True)


def rm_lines(r):
    end2(r)
    r.line(r"AIRLINE\] Apply -> Release lock", "Airline làm thật rồi mở khóa.")


def hoan_tac1(r):
    pha1(r, "/book", r.trip(hotel="SOLD_OUT_999"), tool=True)


def hoan_tac2(r):
    r.reply("Kết quả An nhận được", r.v["bg"])
    r.complete()
    r.since = r.v["moc"]
    r.line(r"HOTEL\] Insufficient inventory -> Log VOTE_ABORT", "Hotel từ chối vì hết phòng.")
    r.line(r"Recv VOTE_ABORT -> Log GLOBAL_ABORT", "Một phiếu từ chối là hủy cả hai.")
    r.line(r"AIRLINE\] Recv GLOBAL_ABORT -> Rollback", "Airline bỏ bản ghi tạm và mở khóa.")
    r.log("Sổ của Airline", "AIRLINE")
    r.check("Cả hai cùng hủy", r.v["bg"].status == "ABORTED", r.v["bg"].body.get("message"))
    r.stock(VN123=10, SOLD_OUT_999=0, note="Kho thật chưa từng bị đụng tới.")


def ba_lenh(r):
    a = r.call("BEGIN: mở giao dịch", "/begin_transaction", r.trip())
    b = r.call("END: chạy 2PC và chốt", "/end_transaction", {"tx_id": a.tx})
    r.complete()
    r.check("BEGIN rồi END: COMMITTED", (a.status, b.status) == ("IN_PROGRESS", "COMMITTED"), "%s → %s" % (a.status, b.status))
    r.check_log(START, WAIT, COMMIT, DONE)
    d = r.call("ABORT sau khi đã commit", "/abort_transaction", {"tx_id": a.tx})
    r.check("Đã commit thì không hủy được: HTTP 409", d.code == 409, d.body.get("detail"))


def ba_lenh2(r):
    a = r.call("BEGIN: mở giao dịch khác", "/begin_transaction", r.trip())
    b = r.call("ABORT: hủy khi chưa chốt", "/abort_transaction", {"tx_id": a.tx})
    r.complete()
    r.check("BEGIN rồi ABORT: ABORTED", b.status == "ABORTED", b.status)
    r.check_log(START, ABORT, DONE)
    r.stock(VN123=9, REX_101=4, note="Chỉ giao dịch đầu bị trừ.")


def co_token(r):
    r.fault("COORD", "Làm Coordinator trả lời chậm 1,5 giây", tool=True, delay_ms=1500)
    out = r.tool("Khách chỉ chờ 0,5 giây rồi gửi lại, luôn dùng cùng một token", "client_chaos.rpc_client", "--timeout", "0.5")
    n = sum("retry" in x for x in out) + 1
    r.check("Gửi %d lần nhưng chỉ có một giao dịch" % n, n > 1 and all_types(r, "COORD").count(START) == 1,
            "%d dòng START_2PC" % all_types(r, "COORD").count(START))
    r.stock(VN123=9, REX_101=4, note="Trừ một lần.")
    r.v["lan"] = n


def khong_token(r):
    out = r.tool("Khách ngây thơ: mỗi lần gửi lại dùng một token mới", "client_chaos.rpc_client", "--timeout", "0.5", "--naive")
    n = sum("retry" in x for x in out) + 1
    r.until(lambda: all_types(r, "COORD").count(DONE) == n + 1, "các yêu cầu trùng chạy xong")
    r.fault("COORD", "", delay_ms=0)
    k = all_types(r, "COORD").count(COMMIT) - 1
    r.check("Gửi %d lần thành %d giao dịch: một chuyến đi bị trừ tiền %d lần" % (n, n, k), k > 1, "%d lần commit" % k)
    r.stock(VN123=9 - k, REX_101=4 - k, note="Đây là lỗi mà token ngăn được.")


def redo1(r):
    r.fault("HOTEL", "Cho Hotel chết khi đã ghi sổ GLOBAL_COMMIT nhưng chưa trừ kho", tool=True, crash_after_commit_log=True)
    a = r.call("Khách An đặt chỗ", "/book", r.trip())
    r.dead("HOTEL")
    r.log("Sổ của Hotel trên đĩa", "HOTEL")
    r.snap("Sổ ghi 5 → 4, nhưng kho trên đĩa vẫn là 5")
    n = r.out[-1]["view"]["rm"]["HOTEL"]
    r.check("Quyết định chung là commit", a.status == "COMMITTED", a.status)
    r.check("Sổ của Hotel đã có GLOBAL_COMMIT", r_types(r, "HOTEL") == ["VOTE_COMMIT", COMMIT], " → ".join(r_types(r, "HOTEL")))
    r.check("File kho của Hotel vẫn chưa trừ", n["src"] == "disk" and n["items"]["REX_101"]["n"] == 5,
            "REX_101 = %s" % n["items"]["REX_101"]["n"])


def redo2(r):
    r.start("HOTEL")
    r.complete()
    r.stock(VN123=9, REX_101=4, note="Hotel đọc sổ và làm nốt (REDO).")
    r.kill("HOTEL", why="Tắt Hotel lần nữa để thử REDO lặp lại")
    r.start("HOTEL")
    r.stock(VN123=9, REX_101=4, note="Bật lại bao nhiêu lần cũng chỉ trừ một lần.")


def rach_ba1(r):
    r.v["trip"] = r.trip()
    r.v["a"] = r.call("An đặt chỗ thành công", "/book", r.v["trip"])
    r.complete()
    r.kill("COORD", "AIRLINE", "HOTEL", why="Mất điện: cả ba server tắt ngang")
    for name in ("COORD", "AIRLINE", "HOTEL"):
        with path(r, name).open("ab") as f:
            f.write(b'{"lsn": 99, "type": "GLO')
        r.raw("Cuối sổ có nửa dòng ghi dở", name, n=1)
    r.check("Cả ba sổ đều có dòng cuối bị hỏng", all(all_types(r, n)[-1] == "(dòng hỏng)" for n in ("COORD", "AIRLINE", "HOTEL")), "3/3 sổ")


def rach_ba2(r):
    r.start("COORD", "AIRLINE", "HOTEL")
    for name in ("COORD", "AIRLINE", "HOTEL"):
        r.raw("Cuối sổ sau khi bật lại", name, n=1)
    r.check("Cả ba tự bỏ nửa dòng rác", not any("(dòng hỏng)" in all_types(r, n) for n in ("COORD", "AIRLINE", "HOTEL")), "3/3 sổ sạch")
    b = r.call("An hỏi lại bằng token cũ", "/book", r.v["trip"])
    r.check("Dữ liệu cũ còn nguyên", b.tx == r.v["a"].tx and b.status == "COMMITTED", b.status)
    r.stock(VN123=9, REX_101=4)


def mat_dien1(r):
    r.v["trip"] = r.trip()
    r.fault("COORD", "Cho Coordinator chết ngay sau khi ghi quyết định", tool=True, crash_after_decision_log=True)
    r.call("Khách An đặt chỗ", "/book", r.v["trip"])
    r.dead("COORD")
    focus(r)
    r.kill("AIRLINE", "HOTEL", why="Mất điện nốt Airline và Hotel")
    r.snap("Cả ba server đều đã tắt, chỉ còn các file trên đĩa")
    r.log("Sổ của Coordinator trên đĩa")
    r.check_log(START, WAIT, COMMIT)


def mat_dien2(r):
    r.start("COORD", "AIRLINE", "HOTEL")
    r.complete()
    r.line(r"Multicast GLOBAL_COMMIT", "Vừa bật là gửi lại quyết định đã ghi.")
    b = r.call("An gửi lại cùng token", "/book", r.v["trip"])
    r.check("An nhận COMMITTED", b.status == "COMMITTED", b.status)
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4, note="Hai bên cùng làm nốt, đúng một lần.")


def ready1(r):
    r.fault("HOTEL", "Cho Hotel chết ngay sau khi ghi phiếu đồng ý vào sổ", tool=True, crash_after_vote_log=True)
    a = r.call("Khách An đặt chỗ", "/book", r.trip())
    r.dead("HOTEL")
    r.log("Sổ của Hotel trên đĩa", "HOTEL")
    r.check("Coordinator không nhận được phiếu nên hủy", a.status == "ABORTED", a.body.get("message"))
    r.check("Hotel đã ghi lời hứa rồi mới chết (trạng thái READY)", r_types(r, "HOTEL") == ["VOTE_COMMIT"], " → ".join(r_types(r, "HOTEL")))


def ready2(r):
    r.start("HOTEL")
    r.complete()
    r.line(r"HOTEL\] Phase 1 recovery complete", "Hotel đọc sổ, nhớ ra mình đang giữ một phòng.")
    r.line(r"HOTEL\] Recv GLOBAL_ABORT -> Rollback -> Release lock", "Nhận quyết định hủy rồi mới mở khóa.")
    r.log("Sổ của Hotel", "HOTEL")
    r.check_log("VOTE_COMMIT", ABORT, name="HOTEL")
    r.stock(VN123=10, REX_101=5)


def lech1(r):
    sau_phieu1(r)
    r.kill("COORD", why="Coordinator cũng chết theo")
    a, h = M().state("AIRLINE"), M().state("HOTEL")
    x, y = a["resources"]["VN123"]["available"], h["resources"]["REX_101"]["available"]
    r.check("Lúc này hai kho đang lệch: Airline đã trừ, Hotel chưa", (x, y) == (9, 5), "VN123=%s, REX_101=%s" % (x, y))


def lech2(r):
    r.start("COORD", "HOTEL")
    r.complete()
    r.line(r"Multicast GLOBAL_COMMIT", "Sổ đã commit nhưng chưa có TX_COMPLETE, nên gửi lại cho cả hai.")
    r.log("Sổ của Airline: không ghi thêm lần nữa", "AIRLINE")
    r.check("Airline đã làm rồi thì chỉ xác nhận", r_types(r, "AIRLINE") == ["VOTE_COMMIT", COMMIT], " → ".join(r_types(r, "AIRLINE")))
    r.check_log(START, WAIT, COMMIT, DONE)
    r.stock(VN123=9, REX_101=4, note="Hai kho khớp lại.")


def mat_phieu(r):
    r.fault("HOTEL", "Phiếu đồng ý của Hotel sẽ bị mất trên đường", tool=True, drop_response=True)
    a = r.call("Khách An đặt chỗ", "/book", r.trip())
    r.complete()
    r.line(r"No valid vote from HOTEL: HTTP 504", "Hotel có trả lời, nhưng thư không tới nơi.")
    r.log("Sổ của Hotel: đã giữ phòng rồi nhả ra", "HOTEL")
    r.check("Không thấy phiếu thì hủy cả hai", a.status == "ABORTED", a.body.get("message"))
    r.stock(VN123=10, REX_101=5)


def mat_ack2(r):
    r.reset()
    mat_ack(r)


T("a1", "40", "Đặt chỗ thành công, xem từng pha",
  "Ba phần ghép lại: Student 3 gửi yêu cầu, Student 1 điều phối, Student 2 giữ hai kho.",
  "Đủ hai phiếu đồng ý thì cả hai bên cùng commit.",
  B("Ba server đang chạy", gioi_thieu,
    (S2, "Airline và Hotel mỗi bên có kho riêng và sổ riêng, không dùng chung file nào."),
    (S1, "Coordinator đứng giữa. Nó không giữ kho, chỉ giữ cuốn sổ quyết định của mình.")),
  B("Pha 1: hỏi phiếu", moc(dat_cham),
    (S3, "Em làm Hotel chậm bằng công cụ gây lỗi, để nhìn được khoảnh khắc ở giữa."),
    (S2, "Airline đã khóa ghế và ghi tạm từ 10 xuống 9. Kho thật vẫn là 10, vì chưa có quyết định.")),
  B("Pha 2: quyết định chung", rm_lines,
    (S1, "Đủ hai phiếu đồng ý, em ghi GLOBAL_COMMIT vào sổ rồi mới báo hai bên."),
    (S2, "Lúc này kho thật mới đổi. Khóa và ghi tạm biến mất.")),
  sao=True, ai=(S1, S2, S3), code=[TM + "Monitor.collect_votes", RM + "prepare_transaction", RM + "commit_transaction"],
  trich="Either both reservations commit, or both abort.")

T("a2", "40", "Một bên hết phòng, bên kia hoàn tác",
  "Airline đã giữ ghế và ghi tạm, nhưng Hotel hết phòng.",
  "Airline chỉ cần bỏ bản ghi tạm. Khách không rơi vào cảnh có vé mà không có phòng.",
  B("Airline giữ ghế, chờ Hotel", moc(hoan_tac1), (S2, "Airline đã giữ ghế và ghi tạm. Hotel thì sắp trả lời là hết phòng.")),
  B("Hotel từ chối, cả hai hủy", hoan_tac2,
    (S1, "Một phiếu không là em hủy cả hai."),
    (S2, "Airline bỏ bản ghi tạm, mở khóa. Kho thật chưa từng bị đụng tới, nên không phải bù lại gì.")),
  sao=True, ai=(S1, S2), code=[RM + "prepare_transaction", RM + "abort_transaction"],
  trich="local concurrency locks, tentative writes, and rollback recovery")

T("a3", "40", "Khóa: chỗ đang giữ thì người khác không lấy được",
  "Hotel từ chối ngay với lý do Lock Conflict, thay vì bắt hai giao dịch chờ nhau. Dòng in ra được so với mẫu slide 54.",
  "Không chờ nhau nên không bị deadlock. Khóa mở thì khách sau đặt được.",
  B("Một giao dịch khác giữ phòng", khoa_truoc, (S2, "Phòng REX_101 đang bị một giao dịch khác khóa.")),
  B("An đặt phòng đó: so với mẫu slide 54", khoa_sau,
    (S2, "Khách đến sau bị từ chối ngay, báo Lock Conflict. Không chờ nhau nên không bao giờ bị deadlock."),
    (S1, "Bên trái là mẫu trong bài giảng, bên phải là dòng server vừa in ra. Đồ án có hai bên nên không có dòng của P2.")),
  B("Khóa mở, An đặt lại", khoa_nha, (S2, "Giao dịch kia bỏ thì khóa mở, An đặt lại được.")),
  ai=(S2, S1), code=[RM + "prepare_transaction"], trich="local concurrency locks, tentative writes, and rollback recovery")

T("a4", "40", "Ba lệnh BEGIN, END, ABORT",
  "Ba lệnh mà đề bài giao đích danh cho Coordinator.",
  "BEGIN mở, END chốt, ABORT hủy. Đã commit thì không hủy được nữa.",
  B("BEGIN rồi END", ba_lenh, (S1, "BEGIN mở giao dịch, END chạy hai pha rồi chốt. Đã commit thì không hủy được nữa.")),
  B("BEGIN rồi ABORT", ba_lenh2, (S1, "Còn nếu chưa chốt thì khách được đổi ý.")),
  code=[TM + "Monitor.begin_transaction", TM + "Monitor.end_transaction", TM + "Monitor.abort_transaction"],
  trich="exposing BEGIN_TRANSACTION, END_TRANSACTION, and ABORT_TRANSACTION primitives")

T("a5", "40", "Nhiều khách đặt cùng lúc",
  "Công cụ của Student 3 gửi nhiều yêu cầu trong cùng một thời điểm.",
  "Không bao giờ bán quá số chỗ, và khách thua không giữ lại chỗ nào.",
  B("5 khách, 1 ghế cuối", nam_khach,
    (S3, "Chuyến VJ456 chỉ còn đúng một ghế. Công cụ của em cho năm khách đặt cùng một lúc. Đúng một người được."),
    (S1, "Coordinator cho các yêu cầu đụng nhau xếp hàng, nên ghế không âm.")),
  B("10 khách, 5 phòng", muoi_khach, (S3, "Còn 10 ghế nhưng chỉ có 5 phòng. Đúng 5 khách được cả hai.")),
  sao=True, ai=(S3, S1), code=[CLI + "run_concurrent", TM + "Monitor.end_transaction"], trich="submits concurrent booking requests")

T("a6", "40", "Token: gửi lại không bị trừ tiền hai lần",
  "So sánh khách dùng token với khách không dùng token, trên cùng một mạng chậm.",
  "Có token: gửi nhiều lần, trừ một lần. Không có token: gửi bao nhiêu lần, trừ bấy nhiêu lần.",
  B("Có token", co_token, (S3, "Khách chờ nửa giây không thấy trả lời nên gửi lại, dùng cùng một token. Kho chỉ bị trừ một.")),
  B("Không có token", khong_token, (S3, "Khách ngây thơ mỗi lần gửi lại dùng một token mới. Một chuyến đi mà trả tiền nhiều lần.")),
  sao=True, ai=(S3, S1), code=[CLI + "book_trip", TM + "Monitor.begin_transaction"],
  trich="handles idempotency tokens (preventing double-charging on retries)")

T("a7", "30", "Ba cuốn sổ: ghi trước, gửi sau",
  "Cả ba server đều có sổ riêng trên đĩa. Ghép lại theo giờ ghi thật để thấy thứ tự.",
  "Không ai nói ra điều gì trước khi điều đó đã nằm trên đĩa.",
  B("Đặt một chuyến", book1, (S1, "Em đặt một chuyến bình thường, rồi mở ba cuốn sổ ra so giờ.")),
  B("So giờ của ba cuốn sổ", theo_gio,
    (S1, "Coordinator ghi GLOBAL_COMMIT trước, hai bên mới nhận được sau đó."),
    (S2, "Airline và Hotel cũng ghi phiếu của mình trước khi trả lời.")),
  sao=True, ai=(S1, S2), code=[WAL + "CoordinatorWAL.append", "resource_managers/rm_wal.py::ResourceManagerWAL.append"],
  trich="maintains a write-ahead recovery log on disk")

T("a8", "30", "Đã ghi sổ, chưa trừ kho thì chết (REDO)",
  "Hotel chết đúng ở giữa: sổ đã ghi 5 → 4, nhưng file kho vẫn là 5.",
  "Bật lại, Hotel đọc sổ và làm nốt, đúng một lần.",
  B("Gây sập giữa hai việc", redo1, (S2, "Trong sổ của Hotel đã ghi phòng từ 5 xuống 4, nhưng kho trên đĩa vẫn là 5.")),
  B("Bật lại Hotel", redo2, (S2, "Hotel đọc sổ và trừ nốt. Bật lại thêm lần nữa cũng không trừ hai lần.")),
  sao=True, ai=(S2, S3), code=[RM + "commit_transaction", RM + "_recover_phase_one"], trich="recovers cleanly if restarted after a crash")

T("a9", "30", "Mất điện lúc cả ba sổ đang ghi dở",
  "Mỗi cuốn sổ có nửa dòng rác ở cuối.",
  "Cả ba tự nhận ra dòng ghi dở, bỏ nó đi và giữ nguyên dữ liệu thật.",
  B("Tắt cả ba, để lại dòng ghi dở", rach_ba1, (S1, "Em tắt cả ba server và để lại nửa dòng chữ ở cuối mỗi sổ.")),
  B("Bật lại cả ba", rach_ba2, (S2, "Bật lại, mỗi server tự dọn sổ của mình. Dữ liệu cũ còn nguyên.")),
  ai=(S1, S2), code=[WAL + "CoordinatorWAL.__init__", "resource_managers/rm_wal.py::ResourceManagerWAL.read_and_repair"])

T("a10", "30", "Mất điện toàn bộ sau khi đã quyết định",
  "Cả ba server cùng chết. Thứ còn lại duy nhất là các file trên đĩa.",
  "Quyết định nằm trên đĩa nên không mất. Bật lại là tự làm nốt.",
  B("Tắt cả ba server", mat_dien1, (S1, "Coordinator đã ghi quyết định nhưng chưa báo cho ai, rồi cả ba máy đều tắt.")),
  B("Bật lại cả ba", mat_dien2,
    (S1, "Mở lại, mỗi bên đọc sổ của mình. Em gửi lại quyết định đã ghi."),
    (S2, "Hai bên cùng làm nốt giao dịch, và chỉ trừ một lần.")),
  sao=True, ai=(S1, S2, S3), code=[TM + "lifespan", RM + "_recover_phase_one"], trich="maintains a write-ahead recovery log on disk")

T("a11", "20", "Mạng chậm quá hạn chờ",
  "Hotel không chết, chỉ trả lời muộn hơn hạn 5 giây.",
  "Quá hạn thì hủy. Câu trả lời đến muộn không lật được quyết định.",
  B("Hotel chậm 6 giây", lambda r: qua_han1(r, tool=True),
    (S3, "Em làm Hotel chậm sáu giây."), (S1, "Em chỉ chờ tối đa năm giây. Quá hạn thì hủy, để khách không phải chờ mãi.")),
  B("Câu trả lời đến muộn", qua_han2, (S2, "Hotel đến muộn, nhưng cũng đã nhận lệnh hủy và không giữ phòng.")),
  sao=True, ai=(S3, S1), code=["client_chaos/chaos_injector.py::arm", TM + "Monitor.collect_votes"],
  trich="simulate network timeouts or participant crashes mid-transaction")

T("a12", "20", "Hotel chết trước khi bỏ phiếu",
  "Hotel chưa hứa gì, nên không còn gì phải giữ.",
  "Không có phiếu thì hủy. Hotel sống lại là làm việc tiếp được ngay.",
  B("Gây sập Hotel", lambda r: truoc_phieu1(r, tool=True),
    (S3, "Em làm Hotel sập khi vừa nhận câu hỏi."), (S1, "Không có phiếu thì em hủy, và gửi lại lệnh hủy cho tới khi Hotel sống lại.")),
  B("Bật lại Hotel", truoc_phieu2, (S2, "Hotel sống lại, xác nhận lệnh hủy, rồi nhận khách mới bình thường.")),
  ai=(S3, S2, S1), code=["client_chaos/chaos_injector.py::arm", RM + "_before_request"],
  trich="simulate network timeouts or participant crashes mid-transaction")

T("a13", "20", "Hotel chết sau khi đã hứa",
  "Hotel đã ghi VOTE_COMMIT vào sổ rồi chết trước khi kịp trả lời.",
  "Đã hứa thì sống lại vẫn phải nhớ lời hứa, và chỉ nhả ra khi có quyết định.",
  B("Gây sập Hotel", ready1, (S2, "Hotel đã ghi lời hứa vào sổ riêng, rồi chết trước khi kịp trả lời. Coordinator không thấy phiếu nên hủy.")),
  B("Bật lại Hotel", ready2, (S2, "Sống lại, Hotel đọc sổ, biết mình còn một phòng đang giữ, rồi nhả ra theo quyết định của Coordinator.")),
  sao=True, ai=(S2, S3), code=[RM + "_recover_phase_one", RM + "_phase_two_loop"], trich="recovers cleanly if restarted after a crash")

T("a14", "20", "Coordinator chết trước khi ghi quyết định",
  "Hai bên đã đồng ý nhưng không biết kết quả, nên bị kẹt (blocking).",
  "Bật lại, sổ không có quyết định nên hủy. Hai bên được mở khóa.",
  B("Gây sập Coordinator", lambda r: wait1(r, tool=True), (S1, "Coordinator sập khi đã đủ hai phiếu nhưng chưa ghi quyết định. Sổ dừng ở WAIT.")),
  B("Hai bên bị kẹt (blocking)", wait2, (S2, "Airline và Hotel đã hứa nên phải giữ khóa và chờ. Đây là blocking, điểm yếu của two-phase commit.")),
  B("Bật lại Coordinator", wait3, (S1, "Bật lại, sổ không có quyết định nên em chọn hủy. Hai khóa được mở, kho không đổi.")),
  sao=True, ai=(S1, S2, S3), code=[REC + "Registry.__init__"], trich="Coordinator crashes in WAIT state after participants vote COMMIT (slide 52)")

T("a15", "20", "Coordinator chết sau khi ghi quyết định",
  "Nhìn bên ngoài giống tình huống trên, nhưng sổ đã có GLOBAL_COMMIT.",
  "Bật lại thì làm tiếp cho xong, không được đổi ý.",
  B("Gây sập Coordinator", lambda r: quyet1(r, tool=True), (S1, "Lần này sổ đã có GLOBAL_COMMIT, nhưng chưa báo cho ai.")),
  B("Bật lại Coordinator", quyet2, (S1, "Em gửi lại đúng quyết định trong sổ. Hai lần sập, hai kết quả khác nhau, chỉ vì một dòng trong sổ.")),
  sao=True, ai=(S1, S3), code=[TM + "lifespan", TM + "Monitor.deliver"], trich="maintains a write-ahead recovery log on disk")

T("a16", "20", "Mới một bên nhận quyết định thì cả hai cùng chết",
  "Tình huống dễ lệch nhất: Airline đã trừ, Hotel chưa, và Coordinator cũng chết.",
  "Sổ chưa có TX_COMPLETE nên Coordinator gửi lại cho cả hai. Bên đã làm chỉ xác nhận.",
  B("Tạo ra lúc hai kho đang lệch", lech1, (S1, "Airline đã trừ ghế, Hotel đang chết, và Coordinator cũng chết. Lúc này dữ liệu đang lệch.")),
  B("Bật lại Coordinator và Hotel", lech2, (S1, "Em gửi lại quyết định cho cả hai."), (S2, "Airline đã làm rồi thì chỉ xác nhận. Hotel làm nốt. Hai bên lại khớp.")),
  ai=(S1, S2), code=[TM + "Monitor.deliver", RM + "commit_transaction"])

T("a17", "20", "Thư bị mất trên đường",
  "Server làm xong nhưng câu trả lời không tới nơi. Mất phiếu và mất xác nhận được xử lý khác nhau.",
  "Mất phiếu thì hủy. Mất xác nhận thì gửi lại, và không trừ hai lần.",
  B("Mất phiếu của Hotel", mat_phieu, (S1, "Hotel có trả lời, nhưng thư bị mất. Em không thấy phiếu nên hủy, và Hotel nhả phòng ra.")),
  B("Mất thư xác nhận của Hotel", mat_ack2, (S1, "Lần này quyết định đã là commit, nên em gửi lại."), (S2, "Hotel nhận hai lần nhưng chỉ trừ một lần.")),
  ai=(S3, S1, S2), code=["client_chaos/chaos_injector.py::arm", TM + "Monitor.acknowledge"],
  trich="simulate network timeouts or participant crashes mid-transaction")
