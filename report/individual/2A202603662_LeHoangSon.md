# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Lê Hoàng Sơn
- MSSV: 2A202603662
- Lớp:  L3 · Track 2
- Repo bài nộp: https://github.com/Son0709/K5-L3L4-Track2-DAY18-LeHoangSon-2A202603662-Data-Pipelines
- Commit được nộp: b804b91
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10; Windows 11 (10.0.26300); pytest 8.4.2 (pluggy 1.7.0, iniconfig 2.3.1, packaging 26.3); engine chỉ dùng thư viện chuẩn (sqlite3, json, hashlib)

## 2. Tóm tắt cách làm

Ý 1 — Luồng tổng thể (CDC → outbox → sink)

- Nguồn là SourceDatabase (SQLite mô phỏng Postgres). Mọi thay đổi ghi vào wal_log, chỉ các bảng trong publication mới được CDC đọc.
- read_cdc_events đọc WAL qua replication slot và trả về envelope kiểu Debezium (op, lsn, before, after) cùng tombstone sau mỗi delete.
- Outbox (M2): ghi order và sự kiện trong cùng một transaction. route_outbox_event gửi sự kiện lên Kafka mô phỏng, key là aggregateid nên cùng một vận đơn nằm cùng partition.
- Sink (M3): consumer đọc theo thứ tự LSN, ghi vào sink trước rồi mới commit offset (at-least-once). Sink có hai kiểu, merge (upsert có guard LSN) và append.

Ý 2 — Bốn lượt đối chứng M3 (crash_after_n=4)

- Golden merge không crash: 5 dòng, 2.650.000 đồng.
- Merge có crash và replay: kết quả y hệt golden, cùng SHA-256, vì upsert lặp lại an toàn.
- Append không crash (baseline): 12 dòng, 7.850.000 đồng. Sai so với golden ngay cả khi không crash, vì append không xóa được và nhận cả sự kiện LSN 109 bị lặp.
- Append có crash và replay: 16 dòng, 10.900.000 đồng, tức thêm đúng 4 dòng so với baseline.
- Ý quan trọng: sai số do kiểu sink (12 so với 5) khác với sai số tăng thêm do replay (16 so với 12).

Ý 3 — Các checkpoint đã hoàn thành

- M1: batch không thấy LX-DEL-001 và DELIVERY_FAILED. CDC có 1 sự kiện delete, 1 tombstone và đủ trạng thái trung gian.
- M2: commit thì có đủ hai bảng, lỗi giữa chừng thì cả hai bảng rỗng.
- M3: như ý 2.
- M4: lag 50.918 byte khi tạm dừng (vượt 32.768), heartbeat đưa lag về 0, drop slot và reclaim đưa WAL còn giữ về 0.
- M5: v1 và v2 được chấp nhận. v3 bị từ chối vì customs_clearance_code bắt buộc mà không có default, v4 bị từ chối vì cod_amount_vnd đổi từ int sang string.

Ý 4 — Giới hạn mô phỏng

- SQLite trong bộ nhớ thay cho Postgres, Kafka và Debezium thật. Không có mạng, replica hay failover thật.
- Crash là một exception được tiêm vào, không phải tiến trình chết thật.
- Partitioning dùng MD5 tất định, offset lưu trong dictionary.
- Registry chỉ kiểm một tập quy tắc BACKWARD đã giản lược, không phải toàn bộ quy tắc Avro hay Schema Registry production.
- Bằng chứng là log pytest lab/results/pytest-core.txt và pytest-edge.txt, không phải một lượt vận hành production.

## 3. Kết quả và bằng chứng

Code: [lab/src/template.py](../../lab/src/template.py). Log chạy thật: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (10 passed) và [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (18 passed). Trước khi chạy, `python lab/tools/check_frozen.py` báo FROZEN OK (17/17 file khớp).

### M1 — Delete Visibility

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (2 passed). Hàm: `run_delete_visibility_drill`.
- Quan sát: nightly batch chỉ trả về trạng thái cuối của bảng nên không có `LX-DEL-001` và không có DELIVERY_FAILED. CDC có đúng 1 sự kiện `op='d'` (`after=None`, `before` chứa `LX-DEL-001`), 1 tombstone (`value=None`) và chuỗi trạng thái của `LX-HOP-001` kết thúc ở COD_COLLECTED.
- Giải thích: batch chỉ chụp trạng thái tại thời điểm đọc nên mất cả dòng đã xóa lẫn các bước trung gian; CDC đọc từ WAL nên giữ đủ lịch sử. Tombstone có `value=None` nên phải kiểm tra trước khi truy cập payload.
- Commit: 59f625d

### M2 — Transactional Outbox

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`. Hàm: `write_order_and_outbox_atomic`, `route_outbox_event`.
- Quan sát: ghi thành công thì `cod_shipments` và `outbox_events` đều có 1 dòng. Với `fail_after_order=True`, `RuntimeError` được ném sau khi ghi order và trước khi ghi outbox; cả hai bảng đều rỗng. Router gửi tới topic `logix.outbox.event.Shipment`, key là `aggregateid`, headers gồm `event_id` và `event_type`; ba sự kiện của `LX-KEY-99` cùng vào một partition và giữ đúng thứ tự.
- Giải thích: hai lần ghi nằm trong cùng một transaction nên cùng commit hoặc cùng rollback, tránh dual write (có order mà thiếu sự kiện). Key theo `aggregateid` giữ thứ tự các sự kiện của một vận đơn.
- Commit: 4ae1f10

### M3 — Crash-and-Replay Proof

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`, kèm edge test (crash sau 2 và sau 8 sự kiện). Hàm: `consume_batch_with_sink`, `run_crash_and_replay_proof` (`crash_after_n=4`).
- Quan sát (bốn lượt đối chứng):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Golden merge, không crash | 5 | 2.650.000 | `f5f29671…fa56` |
| 2. Merge, crash rồi replay | 5 | 2.650.000 | `f5f29671…fa56` (khớp golden) |
| 3. Append, không crash (baseline) | 12 | 7.850.000 | `36500a95…65b9` |
| 4. Append, crash rồi replay | 16 | 10.900.000 | `dee53df5…b65b` |

- Giải thích: merge sau replay khớp golden (`merge_matches_golden=True`) vì upsert có guard LSN lặp lại an toàn, và watermark xóa ngăn replay làm sống lại dòng đã xóa. Append sai theo hai tầng khác nhau: (a) do kiểu sink, 12 dòng so với 5 của golden, vì append không xóa được và nhận cả sự kiện LSN 109 bị lặp; (b) do replay, thêm đúng 4 dòng (16 so với 12, `replay_extra_rows=4`). Crash sau 2 hoặc sau 8 sự kiện đều cho cùng SHA-256 merge.
- Commit: ed59959

### M4 — Replication Slot Hygiene

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`. Hàm: `run_slot_hygiene_drill` (`noise_writes=12`, ngưỡng 32.768 byte).
- Quan sát: lag khi connector tạm dừng là 50.918 byte, `alert_triggered=True`. Sau resume và heartbeat, lag bằng 0. Sau drop slot và reclaim, WAL còn giữ bằng 0.
- Giải thích: slot không tiến lên nên WAL bị giữ lại dù ghi vào bảng không thuộc CDC. Heartbeat là cách phục hồi khi vẫn cần CDC; drop slot chỉ dùng khi không cần duy trì lượt CDC đó.
- Commit: 504f9e8

### M5 — Schema Evolution BACKWARD

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`. Hàm: `check_schema_evolution_backward`.
- Quan sát: v1 được chấp nhận (version 1); v2 thêm `cod_fee_vnd` có default 0 được chấp nhận (version 2). v3 bị từ chối, `breaking_fields=['customs_clearance_code']`, lý do: trường bắt buộc thêm mới không có default. v4 bị từ chối, `breaking_fields=['cod_amount_vnd']`, lý do: đổi type từ `int` sang `string`. Schema bị từ chối không được đăng ký nên version không tăng.
- Giải thích: consumer mới đọc dữ liệu cũ cần default cho trường chưa tồn tại; đổi type làm dữ liệu cũ không đọc được. Đây chỉ là tập quy tắc BACKWARD đã giản lược của registry cục bộ.
- Commit: 6a48e38

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo Docker/dbt.

## 4. Quyết định kỹ thuật

Quyết định ảnh hưởng nhiều nhất đến kết quả là thứ tự **ghi sink trước, commit offset sau** trong `consume_batch_with_sink`, với điểm crash đặt giữa hai bước này.

- Đầu vào: các message chưa commit của group, sắp theo LSN. Đầu ra: số message đã xử lý; offset chỉ được commit (`offset + 1` cho từng partition đã chạm tới) khi cả batch chạy xong.
- Lợi ích: không mất dữ liệu (at-least-once). Nếu crash, offset chưa commit nên lần chạy sau đọc lại từ đầu batch.
- Đánh đổi: có thể nhận trùng, nên sink phải idempotent. Đó là lý do merge (upsert có guard LSN) giữ nguyên kết quả còn append thêm 4 dòng. Nếu đảo thứ tự (commit trước, ghi sau) sẽ thành at-most-once và có thể mất dữ liệu khi crash.
- Quyết định đi kèm: tombstone vẫn được đếm và commit offset dù không ghi vào sink. Nếu không commit, consumer sẽ đọc lại tombstone mãi.
- Khái niệm production và phần mô phỏng: trong production là Kafka consumer group thật, commit offset qua broker và crash là tiến trình chết. Ở đây crash chỉ là `SimulatedCrashError` được ném ra, offset nằm trong dictionary của `LocalKafkaBroker`.

## 5. Khó khăn và cách xử lý

- **Tombstone trong luồng consumer:** tombstone có `value=None` và không có `lsn`, nên bị xếp cuối khi sắp theo LSN. Phải kiểm tra `msg.value is None` trước khi đọc `op`. Kiểm tra lại bằng edge test `test_tombstone_only_batch_does_not_crash_consumer`.
- **Baseline append là 12 chứ không phải 5:** ban đầu dễ nghĩ append sai chỉ do replay. Sau khi chạy lượt append không crash, thấy ngay 12 dòng vì dữ liệu có sự kiện LSN 109 bị lặp và append không xóa được. Vì vậy cần lượt đối chứng thứ ba để tách hai nguồn sai số.
- **Rollback outbox:** test yêu cầu `RuntimeError` được ném ra ngoài và cả hai bảng rỗng. Dùng transaction lồng của engine để `insert_shipment` và `insert_outbox_event` cùng nằm trong một giao dịch, rồi kiểm tra lại bằng test M2.

## 6. Tự đánh giá và sử dụng AI

Tự đánh giá theo [docs/RUBRIC.md](../../docs/RUBRIC.md):

| CP | Điểm tối đa | Trạng thái | Bằng chứng |
|---|---:|---|---|
| M1 — Delete Visibility | 15 | Đạt test M1 | pytest-core.txt |
| M2 — Transactional Outbox | 20 | Đạt test M2 | pytest-core.txt |
| M3 — Crash-and-Replay | 35 | Đạt cả hai tiêu chí crash/replay | pytest-core.txt, pytest-edge.txt |
| M4 — Slot Hygiene | 15 | Đạt test M4 | pytest-core.txt |
| M5 — Schema BACKWARD | 15 | Đạt test M5 | pytest-core.txt |

Phần chưa đạt/giới hạn: không có mục nào chưa đạt theo test được cấp. Số test xanh không thay thế phần kiểm tra code/vấn đáp của TA; engine chỉ là mô phỏng, không phải lượt vận hành Postgres/Kafka/Debezium thật; phần Docker/dbt không thực hiện.

Sử dụng AI: dùng Claude Code (Claude Sonnet 5.5) để đọc đề và hỗ trợ viết code bảy hàm trong `lab/src/template.py` theo từng milestone, và gợi ý dàn ý báo cáo. Tự kiểm chứng: chạy `check_frozen.py`, chạy autograder và edge test sau từng milestone, lưu log thật vào `lab/results/`, tự commit và push từng milestone.

## 7. Tài liệu tham khảo

- Tài liệu được cấp trong repo: README.md, docs/CHECKPOINTS.md, docs/RUBRIC.md, docs/RULES.md, docs/SUBMISSION.md.
- Mã nguồn và dữ liệu được cấp: `lab/src/pipeline_engine.py`, `lab/raw-data/`.
- Công cụ AI: Claude Code (Claude Sonnet 5.5), như đã nêu ở mục 6. Không dùng nguồn ngoài nào khác.
