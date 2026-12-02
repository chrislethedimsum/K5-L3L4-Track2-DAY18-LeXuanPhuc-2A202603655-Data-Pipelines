# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Lê Xuân Phúc
- MSSV: 2A202603655
- Lớp: H201
- Repo bài nộp: https://github.com/chrislethedimsum/K5-L3L4-Track2-DAY18-LeXuanPhuc-2A202603655-Data-Pipelines
- Commit được nộp: a33a5a2
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.15.2, macOS 15.7.8, pytest 8.4.2 (trong `.venv`)

## 2. Tóm tắt cách làm

Bài thực hành hiện thực các thành phần cốt lõi của một pipeline dữ liệu LogiX-VN trên file [template.py](../../lab/src/template.py) theo luồng: `SourceDatabase` (OLTP + WAL + Replication Slot) → Transactional Outbox & Outbox Event Router → `LocalKafkaBroker` → Consumer theo ngữ nghĩa At-Least-Once + `CodSinkTable` (đối chứng `merge` và `append` qua crash/replay) → `LocalSchemaRegistry` (`BACKWARD`). Đã hoàn thành đầy đủ cả 5 Milestone (M1–M5).

**Giới hạn mô phỏng:** Engine của Lab 18 mô phỏng cục bộ bằng SQLite in-memory (`:memory:`) và các lớp Python trong `pipeline_engine.py` để tái hiện WAL, replication slot, Kafka broker và Schema Registry; không thay thế hoàn toàn hệ thống Postgres/Debezium/Kafka production (không có mạng phân tán, consumer group rebalance, Kafka log compaction thực sự hay định dạng binary Avro/Protobuf).

## 3. Kết quả và bằng chứng

Code bài làm tại [template.py](../../lab/src/template.py) và kết quả log kiểm thử lưu tại thư mục [results](../../lab/results/).

### M1 — Delete Visibility

- **Code & commit:** Hàm `run_delete_visibility_drill` trong [template.py](../../lab/src/template.py) (commit M1: chờ cập nhật khi commit).
- **Lệnh kiểm tra & kết quả:**
  - `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → `2 passed, 8 deselected` (`test_m1_batch_misses_hard_delete_and_intermediate_state`, `test_m1_cdc_captures_delete_tombstone_and_intermediate_hops`).
  - `.venv/bin/python lab/src/template.py` → `[M1 Delete Visibility]  batch_saw_delete=False | tombstones=1`.
  - Log tổng hợp lưu tại [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`).

| Tiêu chí so sánh                    | Nightly Batch (`extract_nightly_batch`)                                          | Log-based CDC (`read_cdc_events` trên `logix_m1_slot`)                                             |
| ----------------------------------- | -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Số vận đơn thấy được / ghi nhận xóa | `9/10` vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), `batch_saw_delete = False`  | `1` sự kiện `op="d"` (`key="LX-DEL-001"`, `lsn=14`, `before.cod_amount_vnd=1500000`, `after=None`) |
| Bản ghi Tombstone                   | Không có                                                                         | `1` sự kiện `{"key": "LX-DEL-001", "value": None}`                                                 |
| Lịch sử `LX-HOP-001`                | Chỉ còn trạng thái cuối `COD_COLLECTED`, `batch_saw_intermediate_failed = False` | Đủ 4 trạng thái theo LSN: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`          |

- **Giải thích:** Nightly batch chỉ truy vấn trạng thái hiện tại của bảng `cod_shipments`, nên khi `LX-DEL-001` bị `DELETE` cứng thì dòng đó biến mất hoàn toàn khỏi lần quét, còn `LX-HOP-001` bị ghi đè qua nhiều lần `UPDATE` nên mất dấu trạng thái trung gian `DELIVERY_FAILED`. Ngược lại, Log-based CDC đọc tuần tự từ WAL (`wal_log`) thông qua replication slot được tạo trước khi nạp dữ liệu (`start_lsn=0`), nên giữ nguyên toàn bộ chuỗi chuyển trạng thái, bản ghi xóa `op="d"` và thông điệp tombstone (`value=None`).

### M2 — Transactional Outbox

- **Code & commit:** Hai hàm `write_order_and_outbox_atomic` và `route_outbox_event` trong [template.py](../../lab/src/template.py) (commit M2: chờ cập nhật khi commit).
- **Lệnh kiểm tra & kết quả:**
  - `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → `3 passed, 7 deselected` (`test_m2_outbox_atomic_commit_writes_both_tables`, `test_m2_outbox_rolls_back_both_on_failure_preventing_dual_write`, `test_m2_outbox_router_keys_by_aggregateid_for_partition_ordering`).
  - `.venv/bin/python lab/src/template.py` → `[M2 Outbox Atomic]      committed=True`.
  - Log tổng hợp lưu tại [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`).
- **Hành vi quan sát được:**
  - **Commit thành công (`fail_after_order=False`):** Cả 2 bảng `cod_shipments` và `outbox_events` đều có 1 bản ghi khớp nhau (`aggregateid = "LX-OBX-01"`), hàm trả về `True`.
  - **Tiêm lỗi giữa giao dịch (`fail_after_order=True`):** Lệnh ném `RuntimeError` sau `insert_shipment` kích hoạt rollback toàn bộ transaction SQLite, giúp cả `cod_shipments` và `outbox_events` đều rỗng (`0` dòng), triệt tiêu lỗi Dual Write.
  - **Định tuyến Outbox Event Router:** 3 sự kiện liên tiếp của `aggregateid = "LX-KEY-99"` (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) được đẩy vào cùng topic `logix.outbox.event.Shipment`, giữ `key = "LX-KEY-99"`, toàn bộ cùng rơi vào `partition = 4` với `offset` tăng dần `0, 1, 2`, và gắn đủ headers `{"event_id": ..., "event_type": ...}`.
- **Giải thích:** Đặt thao tác ghi nghiệp vụ và ghi outbox trong cùng một `with db.transaction():` đảm bảo tính nguyên tử (ACID): hoặc cả hai cùng commit, hoặc cả hai cùng rollback khi có sự cố. Việc đặt Kafka key bằng `aggregateid` giúp hàm băm phân vùng (`partition_for_key`) luôn ánh xạ mọi sự kiện của cùng một vận đơn vào đúng một partition, giữ nguyên thứ tự FIFO ở phía consumer.

### M3 — Crash-and-Replay Proof

- **Code & commit:** Hai hàm `consume_batch_with_sink` và `run_crash_and_replay_proof` trong [template.py](../../lab/src/template.py) (commit M3: chờ cập nhật khi commit).
- **Lệnh kiểm tra & kết quả:**
  - `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` → `2 passed, 8 deselected` (`test_m3_crash_and_replay_merge_sink_matches_golden_checksum`, `test_m3_crash_and_replay_detects_append_sink_corruption`).
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -v` → `18 passed` (gồm 5/5 test biên của M3: `test_merge_sink_guards_against_stale_lsn_overwrite`, `test_tombstone_only_batch_does_not_crash_consumer`, `test_multiple_crashes_still_match_golden_checksum`, `test_delete_watermark_blocks_stale_and_equal_lsn_resurrection`, `test_append_control_isolates_replayed_rows`).
  - `.venv/bin/python lab/src/template.py` → `[M3 Crash & Replay]     merge_matches_golden=True | append_corrupted=True`.
  - Log tổng hợp lưu tại [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`) và [pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed`).

| Lượt đối chứng (`crash_after_n=4`) | Số dòng | Tổng COD (VND) | SHA-256                                                            | Ghi chú                                               |
| ---------------------------------- | ------: | -------------: | ------------------------------------------------------------------ | ----------------------------------------------------- |
| 1. Golden Run (Merge, không crash) |     `5` |    `2.650.000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Chuẩn đối chiếu                                       |
| 2. Merge Crash & Replay            |     `5` |    `2.650.000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Khớp 100% Golden (`merge_matches_golden=True`)        |
| 3. Append Baseline (không crash)   |    `12` |    `7.850.000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Sai lệch do mô hình append-only                       |
| 4. Append Crash & Replay           |    `16` |   `10.900.000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | Tăng thêm `+4` dòng do replay (`replay_extra_rows=4`) |

- **Giải thích & tách nguồn sai số:**
  - Consumer đọc theo thứ tự LSN, ghi xuống sink **trước** khi gọi `commit_offset`, và tuyệt đối không commit trong `finally`; do đó khi crash ở thông điệp thứ 4 (`SimulatedCrashError`), 4 thông điệp đầu chưa được commit offset nên lần chạy lại sẽ đọc lại chúng (ngữ nghĩa At-Least-Once).
  - **Merge Sink** dùng `upsert_shipment` có điều kiện giữ LSN tăng dần và `_delete_lsn` watermark nên việc replay lại 4 sự kiện đầu hay gặp bản ghi retry (`LX-2002`, `lsn=109`) đều idempotent, kết quả giữ nguyên `5` dòng, `2.650.000` VND và trùng khít `SHA-256` với Golden Run.
  - **Append Sink** phải tách rõ 2 nguồn sai số: ngay cả khi **không crash** (lượt 3 Baseline), bảng đã phình lên `12` dòng (`7.850.000` VND) vì append giữ nguyên mọi bản ghi `c`/`u` lịch sử, không xóa được `LX-2003` (`op="d"`) và chèn lặp bản ghi retry `LX-2002`; khi **crash sau 4 thông điệp và replay** (lượt 4), 4 thông điệp chưa commit bị chèn lại thêm một lần nữa khiến số dòng tăng từ `12` lên `16` (`replay_extra_rows = 4`, tổng COD tăng lên `10.900.000` VND).

### M4 — Replication Slot Hygiene

- **Code & commit:** Hàm `run_slot_hygiene_drill` trong [template.py](../../lab/src/template.py) (commit M4: chờ cập nhật khi commit).
- **Lệnh kiểm tra & kết quả:**
  - `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → `1 passed, 9 deselected` (`test_m4_slot_hygiene_alerts_on_wal_growth_and_recovers`).
  - `.venv/bin/python lab/src/template.py` → `[M4 Slot Hygiene]       alert_triggered=True | lag_after_hb=0`.
  - Log tổng hợp lưu tại [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`).
- **Số liệu quan sát được (`wal_alert_threshold_bytes=32768`, `noise_writes=12`):**
  - Khi dừng connector (`pause_connector("logix_cod_slot")`) và phát sinh 12 giao dịch nhiễu trên bảng không thuộc publication (`audit_noise`), độ trễ WAL giữ lại đạt **`lag_while_paused_bytes = 50.918` bytes** (> `32.768` bytes) → **`alert_triggered = True`**.
  - **Phục hồi A (Heartbeat):** Gọi `resume_connector` và `emit_heartbeat("logix_cod_slot")` → `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot & Reclaim WAL):** Gọi `drop_replication_slot("logix_cod_slot")` và `reclaim_wal()` → `retained_wal_after_drop_bytes = 0`.
- **Giải thích:** Replication slot lưu `confirmed_flush_lsn` của connector nên khi connector bị tạm dừng mà không xóa slot, mọi bản ghi WAL mới (kể cả từ bảng không nằm trong publication như `audit_noise`) đều bị ghim lại khiến lag tăng vượt ngưỡng cảnh báo. Khi connector chạy lại, `emit_heartbeat` cập nhật `confirmed_flush_lsn` vượt qua các LSN nhiễu giúp đưa lag về `0` mà vẫn giữ slot cho CDC; còn khi ngừng vận hành pipeline dài hạn, phải dùng `drop_replication_slot` kết hợp `reclaim_wal` để giải phóng hoàn toàn dung lượng WAL bị giữ.

### M5 — Schema Evolution BACKWARD

- **Code & commit:** Hàm `check_schema_evolution_backward` trong [template.py](../../lab/src/template.py) (commit M5: chờ cập nhật khi commit).
- **Lệnh kiểm tra & kết quả:**
  - `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
  - `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → `2 passed, 8 deselected` (`test_m5_schema_backward_accepts_additive_column_with_default`, `test_m5_schema_backward_rejects_required_column_without_default_and_type_change`).
  - `.venv/bin/python lab/src/template.py` → `[M5 Schema BACKWARD]    v1_compatible=True`.
  - Log tổng hợp lưu tại [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`).

| Phiên bản schema (`logix.public.cod_shipments-value`) | `compatible` | `registered_version` | `breaking_fields`            | `reasons`                                                                                                 |
| ----------------------------------------------------- | ------------ | -------------------- | ---------------------------- | --------------------------------------------------------------------------------------------------------- |
| `v1_baseline`                                         | `True`       | `1`                  | `[]`                         | `[]` (đăng ký ban đầu)                                                                                    |
| `v2_additive_with_default`                            | `True`       | `2`                  | `[]`                         | `[]` (thêm `cod_fee_vnd`, `required=false`, `default=0`)                                                  |
| `v3_breaking_required_no_default`                     | `False`      | `None`               | `["customs_clearance_code"]` | `New required field 'customs_clearance_code' is missing a default value (breaks BACKWARD compatibility).` |
| `v4_breaking_type_change`                             | `False`      | `None`               | `["cod_amount_vnd"]`         | `Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility).`             |

- **Giải thích:** Theo quy tắc `BACKWARD` (consumer dùng schema mới vẫn đọc được dữ liệu cũ), `v2` hợp lệ và nâng lên version `2` vì cột mới `cod_fee_vnd` có giá trị `default=0` cho các bản ghi cũ. Ngược lại, `v3` thêm trường bắt buộc `customs_clearance_code` không có `default` và `v4` đổi kiểu `cod_amount_vnd` từ `int` sang `string` đều bị từ chối (version giữ nguyên ở `2`) kèm đúng tên trường vi phạm và lý do cụ thể. Lưu ý đây là bộ quy tắc `BACKWARD` giản lược của Lab 18, không thay thế toàn bộ kiểm định Avro/Protobuf trong Schema Registry production.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần tham khảo tùy chọn Docker/dbt (không cộng điểm); tập trung hoàn thiện và kiểm chứng đủ 5 Core Milestones M1–M5.

## 4. Quyết định kỹ thuật

- **Quyết định ở M3 (cốt lõi — At-Least-Once & Offset Commit):** Trong `consume_batch_with_sink`, chỉ gọi `broker.commit_offset(topic, group_id, partition, highest_offset + 1)` **sau khi** toàn bộ vòng lặp ghi xuống sink kết thúc thành công (không đặt trong khối `finally`), đồng thời vẫn ghi nhận offset cao nhất của các thông điệp tombstone (`msg.value is None`) để commit khi lô không crash.
- **Đầu vào/Đầu ra & Đánh đổi:** Đầu vào là danh sách thông điệp chưa commit sắp theo LSN từ `poll_ordered_by_lsn`; đầu ra khi crash giữa batch là dữ liệu đã ghi một phần xuống sink nhưng offset chưa tăng, buộc lần chạy sau replay lại từ đầu batch. Đánh đổi là tránh được **mất dữ liệu** (khác với commit-before-write hay `finally` commit dễ làm mất vĩnh viễn 4 bản ghi nếu crash trước khi ghi xong), nhưng bắt buộc sink phía sau phải **idempotent** (`Merge Sink` kiểm tra `last_lsn` và delete watermark), nếu dùng `Append Sink` sẽ lập tức sinh dòng trùng (`replay_extra_rows = 4`).
- **So với production:** Tương ứng với mô hình Kafka consumer tắt auto-commit (`enable.auto.commit=false`), chỉ commit offset sau khi ghi đích thành công kết hợp lệnh `MERGE` / `ON CONFLICT DO UPDATE WHERE excluded.lsn >= target.lsn` ở kho dữ liệu (như dbt incremental merge hoặc Iceberg/Delta upsert); còn `msg.value is None` là tombstone giúp Kafka log compaction thu gọn khóa đã xóa mà vẫn tiến offset được.
- **Quyết định bổ trợ ở M1:** Tạo replication slot `logix_m1_slot` với `start_lsn=0` trước khi nạp dữ liệu seed và luôn kiểm tra `isinstance(e["value"], dict)` trước khi đọc payload để không lỗi khi gặp tombstone.

## 5. Khó khăn và cách xử lý

- **Lỗi thực tế gặp phải:** Khi chạy kiểm tra ban đầu bằng `python3 -m pytest --version`, hệ thống macOS báo `No module named pytest` (`which pytest` không tìm thấy).
- **Cách xử lý & kiểm tra lại:** Sử dụng môi trường ảo `.venv` đã cài sẵn `pytest==8.4.2` theo `lab/config/requirements.txt` và chạy mọi lệnh kiểm tra qua `.venv/bin/python`. Kiểm chứng lại bằng `.venv/bin/python -m pytest --version` (`pytest 8.4.2`) và `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (`2 passed`).

## 6. Tự đánh giá và sử dụng AI

| Checkpoint                           | Điểm tối đa | Tự đánh giá hiện tại | Trạng thái                                    |
| ------------------------------------ | ----------: | -------------------: | --------------------------------------------- |
| CP1 / M1 — Delete Visibility         |          15 |                   15 | Đạt (`2/2` test M1 passed)                    |
| CP2 / M2 — Transactional Outbox      |          20 |                   20 | Đạt (`3/3` test M2 passed)                    |
| CP3 / M3 — Crash-and-Replay Proof    |          35 |                   35 | Đạt (`2/2` test M3 + `5/5` edge cases passed) |
| CP4 / M4 — Replication Slot Hygiene  |          15 |                   15 | Đạt (`1/1` test M4 passed)                    |
| CP5 / M5 — Schema Evolution BACKWARD |          15 |                   15 | Đạt (`2/2` test M5 passed)                    |
| **Tổng**                             |     **100** |              **100** | Đã hoàn thành toàn bộ M1–M5                   |

- **Sử dụng AI & Tự kiểm chứng:** Sử dụng AI để giải thích yêu cầu từng milestone, hỗ trợ triển khai toàn bộ 7 hàm TODO trong `lab/src/template.py` (M1–M5) và tổng hợp khung báo cáo theo đúng số liệu chạy thật. Đã tự kiểm chứng lại bằng cách đọc đối chiếu từng bước với `pipeline_engine.py`, chạy `check_frozen.py` (`FROZEN OK: 17/17 protected files match.`), chạy smoke test `template.py`, chạy toàn bộ autograder (`10 passed` trong `lab/results/pytest-core.txt`) và `test_edge_cases.py` + `test_frozen.py` (`18 passed` trong `lab/results/pytest-edge.txt`).

## 7. Tài liệu tham khảo

- `docs/student_guide.md`
- `docs/exercises.md`
- `docs/RUBRIC.md`
- `docs/SUBMISSION.md`
- `lab/src/pipeline_engine.py`
