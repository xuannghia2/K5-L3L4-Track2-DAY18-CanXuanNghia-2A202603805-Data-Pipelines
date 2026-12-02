# Báo cáo cá nhân — Lab 18: Data Pipelines

> **BẢN NHÁP DO AI SOẠN — cần học viên tự viết lại trước khi nộp.**
> Code và bản nháp này được Codex triển khai theo yêu cầu. Các log và số liệu bên dưới được tạo bằng chạy chương trình thật. Đây không phải xác nhận học viên đã tự làm hoặc tự giải thích được bài. Theo docs/RULES.md, học viên phải tự viết báo cáo, khai báo AI và tự kiểm chứng; bản nháp này chưa đáp ứng yêu cầu tác giả của bài nộp.

## 1. Thông tin

- Họ và tên: Cấn Xuân Nghĩa.
- MSSV: 2A202603805.
- Khóa: K5, L3/L4, Track2, Day18.
- Repo: https://github.com/xuannghia2/K5-L3L4-Track2-DAY18-CanXuanNghia-2A202603805-Data-Pipelines
- Trạng thái: bản triển khai có AI hỗ trợ, được lưu cùng code và log trong repo cá nhân; chưa nộp LMS. Commit tương ứng là commit chứa bản báo cáo này (tra bằng git log).
- Môi trường kiểm thử: Windows 11 (build 26300), Python 3.12.16, pytest 8.4.2; môi trường `.venv`.
- Bằng chứng môi trường và số liệu: [milestone-evidence.json](../../lab/results/milestone-evidence.json).

## 2. Tóm tắt cách làm

Triển khai bảy hàm trong [template.py](../../lab/src/template.py). SourceDatabase mô phỏng OLTP/WAL và replication slot. CDC đọc thay đổi gồm create/update/delete và tombstone; outbox ghi cùng giao dịch với dữ liệu nghiệp vụ. Router chọn topic theo loại aggregate và dùng mã vận đơn làm key. Consumer áp dụng dữ liệu vào merge hoặc append sink trước khi commit offset.

Bốn lượt M3 dùng broker và sink độc lập: merge không crash, merge có crash/replay, append không crash và append có crash/replay. Lượt bị crash giữ nguyên sink và offset chưa commit để chạy lại toàn bộ batch.

Giới hạn: các thành phần được engine Python/SQLite mô phỏng trong tiến trình. Thí nghiệm không chạy Postgres, Kafka hay Debezium thật; không chứng minh khả năng phục hồi qua process restart, mạng lỗi, rebalance, nhiều consumer hoặc hiệu năng production. Tổng COD được tính đúng theo toàn bộ snapshot của engine, không lọc riêng trạng thái COD_COLLECTED.

## 3. Kết quả và bằng chứng

Các lệnh đã chạy từ root bằng `.venv/Scripts/python.exe`:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

- FROZEN: 17/17 file được bảo vệ khớp manifest.
- [Core log](../../lab/results/pytest-core.txt): 10 passed.
- [Edge/FROZEN log](../../lab/results/pytest-edge.txt): 18 passed.
- [Smoke log](../../lab/results/smoke.txt): chạy hết M1–M5, không crash.
- [Số liệu milestone](../../lab/results/milestone-evidence.json): output chương trình, không sửa tay giá trị.

### M1 — Delete Visibility

Batch còn 9 vận đơn, không có LX-DEL-001, không quan sát được DELIVERY_FAILED của LX-HOP-001. CDC có một delete event với before chứa LX-DEL-001, after=null; tiếp theo là một tombstone với value=null. Các trạng thái của LX-HOP-001 theo WAL là CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED.

Batch đọc trạng thái hiện tại nên không giữ dòng đã xóa hoặc các lần cập nhật trung gian. CDC đọc lịch sử WAL. Code kiểm tra value khác None trước khi truy cập payload để tránh lỗi tombstone.

### M2 — Transactional Outbox

Đối chứng thành công tạo 1 order và 1 outbox record. Khi tiêm RuntimeError ngay sau insert order, cả hai bảng đều có 0 dòng và WAL LSN còn 0. Khối transaction ngoài bao trùm hai lần ghi, nên lỗi giữa chúng rollback cả dữ liệu và WAL mô phỏng.

Sự kiện thử nghiệm đi vào topic logix.outbox.event.Shipment, key LX-EVIDENCE-1, partition 3; headers chứa event_id=evt-evidence-1 và event_type=ShipmentCreated. Payload JSON được giải mã thành dictionary. Key cố định giúp các sự kiện cùng aggregate vào cùng partition; không tạo thứ tự toàn cục giữa các vận đơn.

### M3 — Crash-and-Replay Proof

Crash được tiêm sau 4 thông điệp, sau khi ghi sink nhưng trước khi commit offset.

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56 |
| Merge crash/replay | 5 | 2.650.000 | f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56 |
| Append không crash | 12 | 7.850.000 | 36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9 |
| Append crash/replay | 16 | 10.900.000 | dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b |

Merge trùng golden ở cả số dòng, tổng tiền và checksum. Engine upsert theo shipment_id và bảo vệ bằng LSN; delete watermark ngăn replay cũ làm sống lại vận đơn đã xóa. Append lưu cả lịch sử cập nhật và duplicate có sẵn nên ngay lượt không crash đã nhiều hơn merge 7 dòng và 5.200.000 đồng. Replay làm append tăng thêm đúng 4 dòng và 3.050.000 đồng so với append baseline. Không quy toàn bộ chênh lệch append–merge cho replay.

Consumer vẫn đếm và commit offset của tombstone nhưng không ghi sink. Offset từng partition lấy giá trị lớn nhất đã xử lý cộng 1 sau khi batch thành công. Khi crash, không partition nào được commit bởi hàm này. Điều này biểu diễn at-least-once; sự tương đương kết quả merge trong thí nghiệm không chứng minh giao dịch exactly-once xuyên hệ thống.

### M4 — Replication Slot Hygiene

Với 12 noise writes, lag khi connector bị pause là 50.918 byte, vượt ngưỡng 32.768 byte. Resume rồi heartbeat đưa lag về 0. Drop slot và reclaim đưa retained WAL về 0.

Bảng noise không thuộc publication nhưng vẫn sinh WAL. Slot ngừng xác nhận sẽ giữ WAL đó. Heartbeat trong engine tiến vị trí xác nhận khi connector hoạt động; drop slot chấm dứt việc giữ vị trí CDC, không phải phương án tiếp tục một luồng CDC mà không mất vị trí.

### M5 — Schema Evolution BACKWARD

| Schema thử | Kết quả | Version đăng ký | Lý do |
|---|---|---:|---|
| v1_baseline | Chấp nhận | 1 | Chưa có schema trước |
| v2_additive_with_default | Chấp nhận | 2 | cod_fee_vnd có default=0 |
| v3_breaking_required_no_default | Từ chối | Không đăng ký | customs_clearance_code bắt buộc, thiếu default |
| v4_breaking_type_change | Từ chối | Không đăng ký | cod_amount_vnd đổi int thành string |

Registry chỉ có 2 version được chấp nhận. Candidate bị từ chối không thay đổi latest schema. Bộ kiểm thực hiện tập quy tắc giản lược mà đề cấp; không thay thế kiểm tra đầy đủ của Avro hoặc Schema Registry.

### Docker/dbt (tùy chọn)

Chưa thực hiện phần S1; không chạy cụm Docker/dbt và không có bằng chứng production. Phần này không cộng điểm theo rubric.

## 4. Quyết định kỹ thuật

Dời toàn bộ commit offset ra sau vòng lặp xử lý batch. Nhờ đó một crash giữa batch để lại sink đã ghi một phần và offset cũ, tái hiện rõ yêu cầu replay. Đánh đổi là có thể xử lý lại nhiều thông điệp; merge cần idempotence và bảo vệ LSN, còn append chịu nhân bản. Mỗi lượt đối chứng tạo broker/sink mới để không dùng nhầm offset của lượt trước.

## 5. Khó khăn và cách xử lý

Môi trường ban đầu không tìm được Python bằng lệnh python; py báo No installed Python found. Đã dùng bản Python 3.12.16 có sẵn tại D:/VinAI/.tools/python để tạo `.venv`, sau đó cài pytest đúng 8.4.2 theo requirements được cấp. Các bộ test chính thức đều qua ở lần chạy sau triển khai; không ghi nhận một vòng sửa code do test thất bại. Không chỉnh engine, dữ liệu, test hoặc manifest.

## 6. Đối chiếu rubric và sử dụng AI

Kết quả tự động hỗ trợ các điều kiện kỹ thuật của CP1–CP5, gồm cả hai đối chứng bắt buộc của M3. Không tự khẳng định điểm số: việc đánh giá còn phụ thuộc tác giả bài làm, báo cáo và phần giải thích/vấn đáp của học viên.

Công cụ sử dụng: OpenAI Codex. Codex đã đọc đề, triển khai cả bảy hàm, thiết lập môi trường, chạy lệnh kiểm chứng, ghi output và soạn bản nháp này. Chưa có bằng chứng học viên đã tự chạy lại hoặc tự giải thích được code. Việc được test xanh không giải quyết yêu cầu tự làm theo docs/RULES.md. Trước khi nộp, học viên cần trao đổi với TA về phạm vi hỗ trợ AI, tự thực hiện phần việc được phép và viết báo cáo bằng lời của mình. Không sử dụng bản nháp này để tuyên bố học viên tự viết toàn bộ bài.

## 7. Tài liệu tham khảo

- [Student guide](../../docs/student_guide.md): hướng dẫn API, thứ tự triển khai và cách kiểm chứng.
- [Exercises](../../docs/exercises.md): yêu cầu năm milestone.
- [Rubric](../../docs/RUBRIC.md): điều kiện và bằng chứng.
- [Rules](../../docs/RULES.md): tự làm, AI, FROZEN và bằng chứng.
- [Engine được cấp](../../lab/src/pipeline_engine.py): contract mô phỏng.
- [Submission](../../docs/SUBMISSION.md): tên repo, log, báo cáo và cách nộp.

Không dùng tài liệu hoặc code bên ngoài repo để triển khai; có sử dụng AI như đã khai báo.
