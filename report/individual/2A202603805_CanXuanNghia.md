# Báo cáo cá nhân — Lab 18: Data Pipelines (LogiX-VN)

## 1. Thông tin

* **Họ và tên:** Cấn Xuân Nghĩa
* **MSSV:** 2A202603805
* **Lớp:** K5-L3L4-Track2
* **Repo bài nộp:** `K5-L3L4-Track2-DAY18-CanXuanNghia-2A202603805-Data-Pipelines`
* **Commit gần nhất hiện có trong repo:** `b1e3fa635541fa8e41706d6fe0d62729cf2d3843` (*Store test logs as UTF-8 for GitHub display*) — *(lưu ý: cập nhật lại hash commit mới nhất sau khi commit file báo cáo này)*
* **Môi trường thực tế:** Python `3.12.16` (CPython Windows x86_64), hệ điều hành Windows, `pytest==8.4.2`

---

## 2. Tóm tắt cách làm

Bài thực hành triển khai đủ 7 hàm cốt lõi trong `lab/src/template.py` bao phủ 5 milestone (M1–M5) mà không sửa đổi các file khóa (`pipeline_engine.py`, bộ test và `raw-data`):

* **Luồng CDC → Outbox → Sink:**
  * Đọc thay đổi từ WAL mô phỏng trên `SourceDatabase` (gồm trạng thái trung gian, sự kiện xóa `op='d'` và tombstone `value=None`) để so sánh với batch trích xuất cuối ngày (M1).
  * Ghi đồng thời bản ghi đơn hàng (`cod_shipments`) và sự kiện outbox (`outbox_events`) trong cùng một transaction nguyên tử của SQLite, sau đó định tuyến sự kiện qua `LocalKafkaBroker` theo topic `logix.outbox.event.<aggregatetype>` với khóa phân vùng là `aggregateid` và metadata trong headers (M2).
  * Consumer đọc thông điệp theo thứ tự LSN từ `LocalKafkaBroker`, ghi vào `CodSinkTable` trước khi commit offset (`at-least-once`) và chạy đủ 4 lượt đối chứng giữa chế độ `merge` (upsert/delete theo LSN) và `append` (chỉ ghi nối tiếp) trong kịch bản không crash và crash giữa chừng rồi replay (M3).
  * Kiểm soát vận hành replication slot khi connector tạm dừng gây tích tụ WAL, khắc phục bằng heartbeat và drop slot + reclaim WAL (M4).
  * Kiểm tra tính tương thích schema chiều `BACKWARD` trên `LocalSchemaRegistry` trước khi đăng ký phiên bản mới (M5).
* **Giới hạn của môi trường mô phỏng cục bộ:**
  * Toàn bộ luồng dùng `SourceDatabase` (SQLite in-memory/local), `LocalKafkaBroker` và `LocalSchemaRegistry` chạy trong cùng một tiến trình Python thay vì cụm PostgreSQL WAL, Debezium Connect, Kafka phân tán và Schema Registry độc lập.
  * Mô phỏng này không bao gồm độ trễ mạng thực tế, phân vùng lại consumer group (`rebalance`), lỗi đĩa hay cạnh tranh ghi đồng thời ở quy mô production.

---

## 3. Kết quả và bằng chứng

Toàn bộ mã nguồn thực thi nằm tại `lab/src/template.py`, kiểm tra toàn vẹn file khóa đạt `FROZEN OK: 17/17 protected files match.`.

* **Log kiểm thử lõi (`lab/results/pytest-core.txt`):** `10 passed in 0.03s` (lệnh: `python lab/tools/test_lab.py lab/tests/autograder -q`)
* **Log kiểm thử biên & khóa (`lab/results/pytest-edge.txt`):** `18 passed in 0.63s` (lệnh: `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`)
* **Commit triển khai code và log:** `b6cfc31fa32101eea0c15fcb6dc640b8a2b5301f` (code M1–M5), `4c04ccf88ec4327d4b5fd49bfb46fd41759b0bdf` và `b1e3fa635541fa8e41706d6fe0d62729cf2d3843` (log test UTF-8)

### M1 — Delete Visibility (`run_delete_visibility_drill`)

* **Hành vi quan sát được:**
  * Truy xuất batch cuối ngày chỉ trả về 9 đơn hàng (`LX-1001` đến `LX-1008` và `LX-HOP-001`), hoàn toàn không thấy `LX-DEL-001` (`batch_saw_delete = False`) và không thấy trạng thái trung gian `DELIVERY_FAILED` của `LX-HOP-001` (`batch_saw_intermediate_failed = False`).
  * Luồng log-based CDC từ slot `logix_m1_slot` ghi nhận đầy đủ 1 sự kiện xóa (`op = 'd'`, `lsn = 14`, `before.shipment_id = 'LX-DEL-001'`, `after = None`), 1 sự kiện tombstone (`key = 'LX-DEL-001'`, `value = None`), và trọn vẹn chuỗi trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.
* **Bằng chứng:** `lab/src/template.py` (`run_delete_visibility_drill`), `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`.

### M2 — Transactional Outbox (`write_order_and_outbox_atomic`, `route_outbox_event`)

* **Hành vi quan sát được:**
  * Khi ghi thành công (`fail_after_order=False`): transaction commit đồng thời cả 2 bảng (`cod_shipments`: 1 dòng, `outbox_events`: 1 dòng).
  * Khi mô phỏng lỗi giữa chừng (`fail_after_order=True`): `RuntimeError` được ném ra sau khi insert đơn hàng và trước khi insert outbox; SQLite tự động rollback toàn bộ transaction khiến cả 2 bảng đều rỗng (0 dòng), tránh hiện tượng dual-write lệch dữ liệu.
  * Hàm `route_outbox_event` giải mã JSON payload nếu đang ở dạng chuỗi, định tuyến sang đúng topic `logix.outbox.event.Shipment`, gán `key = aggregateid` (ví dụ `LX-M2-001`) để giữ thứ tự theo từng đơn hàng trong cùng partition, và đính kèm `headers = {"event_id": ..., "event_type": ...}`.
* **Bằng chứng:** `lab/src/template.py`, `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`.

### M3 — Crash-and-Replay Proof (`consume_batch_with_sink`, `run_crash_and_replay_proof`)

Chạy đủ 4 lượt đối chứng độc lập trên tập dữ liệu `lab/raw-data/logix_cod_events.jsonl` với điểm crash giả lập sau `crash_after_n = 4` thông điệp (trước khi commit offset):

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 Checksum | Nhận xét |
| --- | ---: | ---: | --- | --- |
| 1\. Golden (Merge, không crash) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Trạng thái chuẩn cuối cùng |
| 2\. Merge + Crash & Replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Khớp tuyệt đối với Golden (`merge_matches_golden = True`) |
| 3\. Append Baseline (không crash) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Sai lệch do không gộp update và bỏ qua delete |
| 4\. Append + Crash & Replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | Lệch thêm 4 dòng (`replay_extra_rows = 4`), tăng thêm 3.050.000 VND (`append_corrupted = True`) |

* **Phân tích sai số:**
  * Sai số do bản chất `append` (không crash): từ 5 dòng (2.650.000 VND) đội lên 12 dòng (7.850.000 VND) vì mọi bản ghi `c/u/r` đều được chèn thành dòng mới và sự kiện `d` bị bỏ qua.
  * Sai số tăng thêm do `replay` sau crash: tăng thêm đúng 4 dòng (`16 - 12 = 4`) và 3.050.000 VND (`10.900.000 - 7.850.000`) do 4 thông điệp trước crash đã ghi xuống sink nhưng chưa commit offset nên bị xử lý lặp lại khi replay. Trong khi đó, `merge` sink có tính lũy đẳng (idempotent upsert/delete theo khóa và LSN) nên cho kết quả khớp 100% với Golden.
* **Bằng chứng:** `lab/src/template.py`, `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`.

### M4 — Replication Slot Hygiene (`run_slot_hygiene_drill`)

* **Hành vi quan sát được:**
  * Sau khi tạo slot `logix_cod_slot`, tạm dừng connector và ghi 12 sự kiện nhiễu (`noise_writes=12`), độ trễ WAL đạt `lag_while_paused_bytes = 50918` byte, vượt ngưỡng cảnh báo `32768` byte (`alert_triggered = True`).
  * Khôi phục A (Heartbeat): gọi `resume_connector` và `emit_heartbeat` giúp đẩy LSN của slot tiến lên, đưa `lag_after_heartbeat_bytes = 0`.
  * Khôi phục B (Dừng dài hạn): gọi `drop_replication_slot` và `reclaim_wal` giải phóng toàn bộ WAL bị giữ, đưa `retained_wal_after_drop_bytes = 0`.
* **Bằng chứng:** `lab/src/template.py`, `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`.

### M5 — Schema Evolution BACKWARD (`check_schema_evolution_backward`)

Kiểm tra tuần tự 4 phiên bản trên subject `logix.public.cod_shipments-value` (từ `lab/raw-data/schema_versions.json`):

* **`v1_baseline`:** Chấp nhận (`compatible = True`, `registered_version = 1`) vì chưa có schema trước đó.
* **`v2_additive_with_default`:** Chấp nhận (`compatible = True`, `registered_version = 2`) vì thêm trường mới `cod_fee_vnd` có `required = False` và `default = 0`.
* **`v3_breaking_required_no_default`:** Từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["customs_clearance_code"]`, lý do: `"customs_clearance_code: new required field has no default"`.
* **`v4_breaking_type_change`:** Từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["cod_amount_vnd"]`, lý do: `"cod_amount_vnd: type changed from int to string"`.
* **Bằng chứng:** `lab/src/template.py`, `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

* Phần tham khảo Docker/dbt (`docs/references/docker/`) không yêu cầu nộp log pytest; bỏ qua phần triển khai thực tế trên Docker trong phạm vi báo cáo này.

---

## 4. Quyết định kỹ thuật

* **Quyết định chọn cơ chế ghi sink trước — commit offset sau (`at-least-once`) kết hợp `merge` sink lũy đẳng trong `consume_batch_with_sink`:**
  * **Đầu vào / đầu ra:** Nhận luồng thông điệp sắp xếp theo LSN từ `poll_ordered_by_lsn`; chỉ khi toàn bộ batch ghi xuống sink thành công (không vướng `SimulatedCrashError`) mới gọi `broker.commit_offset(...)` cho từng partition (tuyệt đối không đặt commit trong khối `finally`).
  * **Đánh đổi:** Cách làm này chấp nhận khả năng xử lý lặp lại thông điệp khi consumer sập giữa chừng (như đã thấy ở `append` sink tăng từ 12 lên 16 dòng), nhưng đảm bảo không bao giờ mất dữ liệu (`no data loss`). Khi kết hợp với `merge` sink kiểm soát theo khóa chính và LSN, bài toán trùng lặp được triệt tiêu mà không cần giao dịch phân tán 2PC tốn kém.
  * **Phân biệt với production:** Ở production (Kafka + Sink Connector/Flink/Spark), consumer cần xử lý thêm rebalance partition, dead-letter queue (DLQ) cho thông điệp lỗi định dạng, và theo dõi consumer lag liên tục thay vì chỉ một vòng lặp đồng bộ cục bộ như trong `pipeline_engine.py`.

---

## 5. Khó khăn và cách xử lý

* **Định dạng mã hóa file log test trên Windows:** Khi xuất log `pytest` bằng PowerShell, file log có thể bị lưu ở định dạng UTF-16 khiến GitHub không hiển thị trực tiếp được nội dung. Cách xử lý: chuyển đổi và lưu lại `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt` dưới dạng UTF-8 (thể hiện qua commit `b1e3fa635541fa8e41706d6fe0d62729cf2d3843`) và xác nhận lại kết quả pass 10/10 core test, 18/18 edge & frozen test.
* **Xử lý tombstone và thứ tự commit offset khi crash:** Cần đảm bảo bản ghi tombstone (`msg.value is None`) vẫn được tính vào số lượng thông điệp đã xử lý để không kẹt offset, đồng thời vẫn bỏ qua bước ghi sink; ngoài ra chỉ cập nhật offset sau vòng lặp để khi `SimulatedCrashError` xảy ra thì offset không bị đẩy lên trước.

---

## 6. Tự đánh giá và sử dụng AI

* **Đối chiếu Rubric (`docs/RUBRIC.md`):**
  * **CP1 / M1 (15/15):** Đạt — đủ bằng chứng batch bỏ sót và CDC bắt đủ delete, tombstone, trạng thái trung gian.
  * **CP2 / M2 (20/20):** Đạt — đủ chứng minh atomic commit/rollback và định tuyến đúng topic, key, headers.
  * **CP3 / M3 (35/35):** Đạt đủ cả 2 tiêu chí bắt buộc — Merge sau replay khớp tuyệt đối Golden (5 dòng, 2.650.000 VND, cùng SHA-256) và Append tăng từ 12 lên 16 dòng khi replay 4 thông điệp.
  * **CP4 / M4 (15/15):** Đạt — lag 50.918 > 32.768 byte, heartbeat về 0, drop + reclaim về 0.
  * **CP5 / M5 (15/15):** Đạt — v1, v2 hợp lệ; v3, v4 bị từ chối kèm đúng tên trường và lý do.
  * **Tổng tự đánh giá:** 100/100 điểm chính (đã vượt qua `check_frozen.py`: 17/17 file khớp).
* **Khai báo sử dụng AI:**
  * Có sử dụng công cụ AI (Codex / Gemini) hỗ trợ triển khai, rà soát hàm M1–M5 và tổng hợp cấu trúc báo cáo.
  * Toàn bộ mã nguồn và kết quả đã được tự chạy kiểm chứng trực tiếp trên máy cục bộ bằng `check_frozen.py`, `pytest-core` và `pytest-edge` trước khi nộp bài.

---

## 7. Tài liệu tham khảo

* Tài liệu hướng dẫn nội bộ của Lab 18: `README.md`, `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/SUBMISSION.md`, `docs/RULES.md`.