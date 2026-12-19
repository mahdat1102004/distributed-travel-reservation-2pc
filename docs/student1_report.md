# Track B · Student 1 · TP Monitor / 2PC Coordinator

## Đối chiếu với đề thi

Nguồn phân công là *Projects_Final exam.pdf*, trang 1–2, Track B. Một giao dịch đặt vé và phòng có cùng mã `tx_id`. Coordinator đưa ra một quyết định chung. Airline và Hotel sở hữu dữ liệu, khóa và cập nhật cục bộ.

| Yêu cầu | Hiện thực | Cách kiểm chứng |
|---|---|---|
| TP Monitor, Hình 1-10 | `coordinator/tp_monitor.py` điều phối hai RM qua HTTP. Client có thể dùng một lệnh `POST /book`. | Kiểm tra cùng mã giao dịch trong WAL của cả ba dịch vụ. |
| BEGIN_TRANSACTION, Hình 1-8 | `POST /begin_transaction` nhận thông tin chuyến đi, cấp UUID, lưu token và dữ liệu trong `START_2PC` trước khi hỏi RM. | Nhận `IN_PROGRESS`, truy vấn trạng thái trả `WAITING`. |
| END_TRANSACTION | `POST /end_transaction` nhận `tx_id`, chạy 2PC. | Cần một `VOTE_COMMIT` đúng `tx_id` từ mỗi `server` (AIRLINE và HOTEL). |
| ABORT_TRANSACTION | `POST /abort_transaction` nhận `tx_id`, ghi hủy rồi gửi đến cả hai RM. | Hủy lặp lại an toàn. Hủy sau commit trả HTTP 409. |
| Pha 1, VOTE_REQUEST | Hai lệnh `POST /prepare` song song mang `tx_id, resource_id, quantity`. Cùng hạn chờ mặc định 5 giây. | Ghi WAIT trước prepare. Thử lại 503 khi RM đang phục hồi. Mặc định hủy ngay khi nhận 504 hoặc lỗi kết nối. Đặt COORD_RETRY_TRANSPORT=1 để thử lại các lỗi này đến hạn. Phiếu sai, từ chối hoặc quá hạn dẫn đến abort. |
| Pha 2 | Ghi `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT`, flush và fsync trước khi gửi `/commit` hoặc `/abort`. | Chỉ chấp nhận HTTP 200 kèm ACK đúng `tx_id` từ RM đã xác minh qua `/health`. Gửi lại cho bên còn thiếu, ghi `TX_COMPLETE` khi đủ hai ACK. |
| Write-ahead recovery log | `coordinator/coord_wal.py` ghi JSON Lines có LSN vào `storage/coord_wal.log`. `coord_recovery.py` dựng lại chỉ mục và quyết định trước khi nhận HTTP. | Chạy hai ca sập tiến trình bên dưới. Giữ coord_wal.last cùng coord_wal.log. Bản sao dòng cuối có SHA-256 giúp khôi phục dòng cuối bị cắt một phần hay mất trọn, hoặc loại phần ghi dở phía sau. Dừng trước khi phát lại nếu hỏng giữa log, sai LSN hoặc bản sao khác dòng tương ứng trong WAL. |

### Vì sao BEGIN nhận sẵn dữ liệu chuyến đi

Hình 1-8 còn có READ và WRITE. Đề chỉ yêu cầu Student 1 cung cấp BEGIN, END và ABORT. Trong hệ này, thân giao dịch luôn gồm đúng hai thao tác ghi là trừ chỗ chuyến bay và trừ phòng. BEGIN khai báo hai thao tác đó và lưu vào WAL. Mỗi RM thực hiện ghi tạm khi nhận `/prepare`, trước khi bỏ phiếu. Dữ liệu chính chỉ đổi sau `GLOBAL_COMMIT`, nên tính nguyên tử được giữ nguyên và RM chỉ giữ khóa trong lúc chạy 2PC.

### Trace console

Trace theo mẫu *Lect05*, trang PDF 54, có thêm `tx_id` để phân biệt các giao dịch chạy xen kẽ. Đoạn dưới lấy từ một lần chạy ba tiến trình thật, khi khách sạn hết phòng. Mã giao dịch đã được rút gọn.

```text
[COORD] Tx_3413df75 Started -> Log START_2PC
[COORD] Multicast VOTE_REQUEST (Tx_3413df75)
[AIRLINE] Recv VOTE_REQUEST tx=Tx_3413df75 resource=VN123 quantity=1
[HOTEL] Recv VOTE_REQUEST tx=Tx_3413df75 resource=SOLD_OUT_999 quantity=1
[AIRLINE] Log VOTE_COMMIT -> Reply VOTE_COMMIT
[HOTEL] Insufficient inventory -> Log VOTE_ABORT -> Reply VOTE_ABORT
[COORD] Recv VOTE_COMMIT from AIRLINE: Prepared and Locked (Tx_3413df75)
[COORD] Recv VOTE_ABORT from HOTEL: Insufficient inventory (Tx_3413df75)
[COORD] Recv VOTE_ABORT -> Log GLOBAL_ABORT (Tx_3413df75)
[COORD] Multicast GLOBAL_ABORT (Tx_3413df75)
[AIRLINE] Recv GLOBAL_ABORT -> Rollback -> Release lock -> Reply ACK
[COORD] Recv ACK from HOTEL (Tx_3413df75)
[COORD] Recv ACK from AIRLINE (Tx_3413df75)
[COORD] Recv ACK from all -> Log TX_COMPLETE (Tx_3413df75)
[SYSTEM] Tx_3413df75 Aborted Cleanly.
```

Khi không nhận được phiếu hợp lệ, trace ghi `No valid vote` hoặc `Vote timeout` thay cho `Recv VOTE_ABORT`. Khi phục hồi giao dịch chưa có quyết định, trace ghi `Recovery: no decision in WAL -> Log GLOBAL_ABORT`.

## Liên hệ tài liệu môn học

Số trang dưới đây tính theo thứ tự trong từng PDF, bắt đầu từ 1.

- *Syllabus*, trang 1–3 và *Lect01_Overview*, trang 2, 5, 12 đề cập middleware, tính trong suốt và hệ thông tin phân tán. Client gửi một chuyến đi, TP Monitor lo việc liên lạc với hai cơ sở dữ liệu độc lập.
- Tanenbaum & van Steen, *Distributed Systems: Principles and Paradigms*, ấn bản 2, mục 1.3.2, trang PDF 40–42. Hình 1-8 mô tả các thao tác giao dịch. Hình 1-9 minh họa giao dịch lồng nhau, giúp giải thích việc chia chuyến đi thành hai phần. Trong bài này hai RM tham gia cùng một 2PC theo Hình 1-10, không có cơ chế commit độc lập cho giao dịch con.
- Mục 8.5.1, trang PDF 374–379, cùng *Lect05_transactions_and_fault_tolerance*, trang 11, 29–32 mô tả TP Monitor, biểu quyết, máy trạng thái và ghi nhật ký trước khi gửi thông điệp. Khi đang chờ phiếu, Coordinator trả `WAITING`. Khi Coordinator sập, RM đã bỏ phiếu thuận có thể phải giữ khóa cho đến khi biết quyết định.
- *Lect11_web_services_soa*, trang PDF 25 và 34 đề cập hợp đồng OpenAPI và giới hạn của 2PC. FastAPI công bố `/docs` và `/openapi.json`. Hệ thống giữ 2PC theo đề và chấp nhận khả năng bị chặn khi có sự cố.
- README của nhóm, mục 6.2, 6.4 và 7.2 quy định thêm token, ACK, retry, truy vấn trạng thái và điểm mô phỏng sự cố. Cùng token và cùng dữ liệu trả lại giao dịch cũ kể cả sau restart. Dùng lại token với dữ liệu khác trả 409. Không dùng lại token khi muốn đặt chuyến mới.

## Chạy và trình diễn

Tại thư mục gốc repo, chạy `python -m pip install -r requirements.txt`. Mở ba terminal, mỗi terminal chạy một lệnh.

```powershell
python -m resource_managers.rm_server --name AIRLINE --port 8001
python -m resource_managers.rm_server --name HOTEL --port 8002
python -m coordinator.tp_monitor
```

Nếu dùng Docker Engine, chạy `docker compose up --build -d` thay cho ba terminal. Compose dùng tên dịch vụ nội bộ và ba volume riêng. Không chạy mock Coordinator hoặc workbench của Student 2 cùng lúc trên các cổng này. Dùng dữ liệu demo riêng để tránh lẫn lịch sử với lần chạy mock.

Mở [Swagger](http://127.0.0.1:8000/docs) hoặc dùng PowerShell. Ví dụ sau đặt một chuyến và gửi lại cùng yêu cầu.

```powershell
$url = 'http://127.0.0.1:8000'
$trip = @{idempotency_token=[guid]::NewGuid().ToString(); flight_id='VN123'; flight_qty=1; hotel_id='REX_101'; hotel_qty=1}
$body = $trip | ConvertTo-Json
Invoke-RestMethod "$url/book" -Method Post -ContentType application/json -Body $body
Invoke-RestMethod "$url/book" -Method Post -ContentType application/json -Body $body
Invoke-RestMethod "$url/wal" | Select-Object -ExpandProperty lines
```

Mở `client_chaos/dashboard/index.html`, chọn Student 1 để xem WAL và Student 2 để xem tồn kho. Với seed mới, VN123 từ 10 xuống 9 và REX_101 từ 5 xuống 4. Đổi sang token mới và `SOLD_OUT_999` để kiểm tra hủy, cả hai tồn kho giữ nguyên. Dùng ba API riêng trong Swagger để demo BEGIN rồi END hoặc BEGIN rồi ABORT.

## Phục hồi và kết quả kiểm thử

Dùng `python -m pytest -q` cho toàn repo hoặc `python -m pytest -q tests/test_coord_mock.py tests/test_coord_integration.py` cho Student 1. Lần kiểm tra trên Windows bằng Python 3.14 có 43 ca đạt, gồm 30 ca Coordinator. Kiểm thử tích hợp tự cấp cổng và thư mục tạm, khởi chạy ba tiến trình thật và kiểm tra cả hai RM đang giữ khóa lúc Coordinator sập.

| Điểm sập trong POST /chaos/config | WAL lúc sập | Kết quả sau khởi động lại |
|---|---|---|
| `{"crash_after_votes_collected":true}` | Có START_2PC và WAIT, chưa có quyết định | Ghi GLOBAL_ABORT trước khi phục vụ, giải phóng khóa, không trừ kho. |
| `{"crash_after_decision_log":true}` với hai phiếu thuận | Đã ghi GLOBAL_COMMIT, chưa gửi | Gửi lại commit, mỗi kho giảm đúng một lần, đủ ACK thì ghi TX_COMPLETE. |

Để demo thủ công, bật một cờ trên Swagger rồi gọi `/book` với token mới và tài nguyên còn chỗ. Kết nối sẽ bị ngắt. Khởi động lại Coordinator với cùng thư mục dữ liệu hoặc chạy `docker compose start coordinator`. Gửi lại đúng yêu cầu cũ và kiểm tra WAL. Cờ sự cố chỉ tồn tại trong RAM.

Các ca mock kiểm tra thêm timeout, mất kết nối, 503/504, 409, phiếu lỗi, ACK sai mã, hai END đồng thời, token xung đột, mã mới sau restart, cắt đuôi WAL, presumed abort, định dạng trace và lỗi ghi ra console. Với mã lạ, truy vấn trạng thái ghi presumed abort trước khi trả lời.

## Hợp đồng cho Student 3

- Chọn /book hoặc BEGIN rồi END hay ABORT. /book cùng token sau BEGIN chỉ trả trạng thái. BEGIN không tự hết hạn trong lúc server chạy.
- GET /transactions/{tx_id} chỉ đọc và trả 404 nếu chưa BEGIN. GET /transaction_status/{tx_id} dành cho RM, có thể ghi presumed abort cho mã lạ. END và ABORT vẫn trả 404 cho mã này.
- Cùng tài nguyên sẽ xếp hàng theo thứ tự khóa chuyến bay rồi khách sạn. Hạn chờ phiếu bắt đầu khi đến lượt. Client hết thời gian chờ nên truy vấn lại hoặc gửi cùng token và dữ liệu.
- Khi có phiếu từ chối, Coordinator hủy ngay. Sau quyết định, chờ ACK tối đa min(0,5 giây, COORDINATOR_TIMEOUT) trước khi trả client. Việc phát lại tiếp tục ở nền. TX_COMPLETE đánh dấu đủ ACK.
- Luôn sao lưu hoặc reset đồng bộ cả hai tệp WAL Coordinator và dữ liệu của hai RM khi đã dừng dịch vụ. Chỉ reset trên dữ liệu demo riêng.

## Phạm vi và giới hạn

- Dùng nguyên hai RM Student 2 trên main. Trước mỗi prepare, commit, abort và mỗi lần thử lại, Coordinator gọi GET /health để xác minh AIRLINE hoặc HOTEL và trạng thái READY. Phản hồi vote và ACK phải có đúng tx_id. Nếu có thêm server, giá trị cũng phải khớp. URL cần ổn định giữa hai lời gọi và không được cân bằng tải qua hai RM khác vai trò. Kiểm tra này không xác thực mật mã. Nếu trỏ nhầm dịch vụ, sửa URL và khởi động lại với cùng WAL để gửi lại quyết định còn thiếu ACK.
- Chạy một tiến trình Coordinator, một worker ghi WAL. Giữ nguyên dữ liệu của cả ba dịch vụ qua restart. Mất hẳn ổ đĩa hoặc nhiều Coordinator cùng ghi không nằm trong mô hình này.
- COMMITTED và ABORTED phản ánh quyết định bền vững. Nếu RM chưa liên lạc được, trạng thái vật lý có thể tạm thời khác nhau. Theo dõi TX_COMPLETE để biết cả hai đã xác nhận. Khi restart chỉ gửi lại quyết định chưa hoàn tất.
- Các API chaos phục vụ demo cục bộ, không có xác thực. Không công khai ra Internet. Thử nghiệm mô phỏng sập tiến trình, chưa kiểm chứng mất điện vật lý.
- Đã kiểm tra `docker compose config --quiet`. Đã chạy thật bằng Docker Compose trên Linux, Python 3.11: 43 ca kiểm thử đạt trong container, sáu kịch bản của README cùng hai ca bổ sung (đóng băng Hotel để tạo timeout, `down` rồi `up` giữ volume) đều đúng. Xem [trace](sample_trace_output.txt). Tab Student 1 đã được kiểm tra hiển thị bằng Edge với dữ liệu WAL mẫu. Kiểm thử HTTP dùng code RM thật. Phần client và công cụ chaos của Student 3 nằm ngoài phạm vi này.
