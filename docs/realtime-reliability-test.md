# Kiểm chứng nâng cấp realtime & tương thích Batch (11/12/2026)

## Quyết định thiết kế & 6 hạng mục cải tiến đã triển khai

1. **Pipeline 3 pha theo khóa phân vùng (Fix Race Condition & Write Amplification — `streaming/main.py`, `sinks/cooc.py`, `sinks/products.py`)**:
   - **Phase 1 (partition theo `user_id`)**: ghi `user:recent`, `user:bought` (idempotent), cập nhật `rt:sess:*` và trích xuất delta `(cnt, pair)` cục bộ.
   - **Phase 2A (`(day, product_id)`)**: gom tổng `cnt` trong Spark và ghi `rt:cooc:cnt:{YYYYMMDD}` một lần để mọi mẫu số đồng nhất trước khi tính similarity.
   - **Phase 2B (partition theo `product_id`)**: gom delta cặp, cập nhật `rt:cooc:pair:{YYYYMMDD}:{pid}` và gọi `refresh_similarity` **đúng 1 lần/sản phẩm/micro-batch**; ghi `rt:prod:{pid}` theo `max_by(epoch)` một lần/sản phẩm.
   - **Phase 3 (partition theo `user_id`, tái sử dụng shuffle của Phase 1)**: chạy `update_realtime` sau stage barrier nên luôn đọc `sim:cooc` mới nhất 100%.
2. **Delivery Guarantee & Fail-stop an toàn (Fix Task Retry & CrashLoop — `streaming/main.py`, `streaming/recovery.py`, `infra/compose.stream.yml`)**:
   - Cấu hình `spark.task.maxFailures=1` và `spark.speculation=false` để chặn Spark tự retry task làm cộng trùng âm thầm trên các sink non-idempotent (`HINCRBY`, `ZINCRBY`, `rec:rt`).
   - `begin_events_batch` dùng giao dịch atomic `WATCH`/`MULTI` trên Redis; khi phát hiện batch dở dang sẽ ghi `events_recovery_blocked=1` vào `rt:meta:stream` (phát ra Prometheus metric `stream_recovery_blocked`) và dừng hẳn; Docker Compose đặt `restart: on-failure:3` để không rơi vào crash loop vô hạn.
3. **Giới hạn bộ nhớ Redis & tương thích `volatile-lru` (Fix Unbounded State — `streaming/sinks/cooc.py`)**:
   - Chuyển raw state sang **daily event-time buckets** (`rt:cooc:cnt:{YYYYMMDD}`, `rt:cooc:pair:{YYYYMMDD}:{pid}`) với cửa sổ trượt `COOC_HORIZON_DAYS=7`, tất cả đều có TTL (`8 ngày`) và tự động `UNLINK` bucket cũ theo event-time (`evict_old_buckets`).
   - Giới hạn kích thước hash thô mỗi ngày/sản phẩm bằng `COOC_MAX_RAW_PAIRS=500` (prune khi vượt 2× ngưỡng) để `HGETALL` luôn nhanh, không block Redis serving và bảo vệ bước `validate` (< 95% maxmemory) của Pair 1 Batch.
4. **Trending chuẩn Event-time & tối ưu Spark Jobs (`streaming/sinks/trending.py`, `streaming/main.py`)**:
   - Dọn window nội bộ bằng **event-time eviction** (`rt:trend:active_windows`, giữ tối đa ~14 windows thay vì phình RAM khi replay `--speed 60`/`--speed 0`).
   - Sửa edge-case của `publish()`: late event chạm vào window đang xuất bản vẫn được republish; danh mục biến mất ở window mới bị `UNLINK` khỏi `trend:cat:{c}` để API fallback sạch về `pop:cat:{c}`.
   - Gom thống kê batch về 1 action `agg` và chạy trending trong 1 `mapPartitions` duy nhất.
5. **Đóng gói Docker chạy Offline & Cô lập biến môi trường với Batch (`streaming/Dockerfile`, `infra/compose.stream.yml`, `.env.example`)**:
   - Tải sẵn toàn bộ 11 JAR của `spark-sql-kafka-0-10_2.12:3.5.1` vào `/opt/spark/jars/` ngay lúc `docker build` (`RUN`).
   - Dùng biến riêng `STREAM_DRIVER_MEMORY=2g` (tách biệt hoàn toàn khỏi `SPARK_DRIVER_MEMORY` mặc định `8g` của `batch/spark_session.py` khi nạp `.env` qua `scripts/load-env.ps1`).
6. **Observability chuẩn Prometheus & Decoupling Metadata (`streaming/monitoring/`, `infra/monitoring/make_dashboard.py`, `serving/app/redis_repository.py`, `batch/redis_loader.py`)**:
   - Đổi toàn bộ 6 metric `*_total` sang `CounterMetricFamily`; xuất `stream_recovery_blocked`, `stream_kafka_committed_offset` (đọc từ Spark `sources[].endOffset`) và **`stream_kafka_consumer_lag` chính xác từng partition**.
   - Throttle background `KeyCounter` SCAN (`count=500`, nghỉ `5ms`, chu kỳ `120s`); bổ sung fallback `batch:prod:{pid}` (có TTL 30 ngày để không chiếm ngân sách 1 GiB non-TTL của Batch) trong `RedisRepository` và `batch/redis_loader.py`.

## Kết quả kiểm chứng thực tế (11/12/2026)

| Kiểm tra | Môi trường | Kết quả |
|---|---|---|
| Unit tests Pair 2 (`ingestion`, `serving`, `streaming`, `ui`) | Windows + JDK `17.0.21.1` (`.venv`) | **67 passed**, 0 failed |
| Pair 1 full tests (`batch/tests`, `evaluation/tests`) | Linux Spark 3.5.1 + Redis `8.10.2` (DB 15) | Toàn bộ `batch/tests` & `evaluation/tests` pass, giữ nguyên tương thích 100% |
| Spark E2E pipeline (`streaming/tests/test_pipeline.py`) | Linux container `recsys-streaming` + Redis `8.10.2` | **2 passed**: dedup, 3-phase cooc, trending, restart không cộng trùng, TTL > 0 |
| **Real Spark process crash & rebuild** (`streaming/tests/test_real_crash.py`) | 3 tiến trình Spark thật (`os._exit(1)` giữa batch) + Redis `8.10.2` | **1 passed**: crash giữa Phase 2 → restart bị chặn fail-stop (`events_recovery_blocked=1`, count giữ nguyên 2 không thành 4) → `reset_speed` giữ nguyên `rec:batch` → replay sạch khớp 100% |
| **Bounded co-occurrence memory benchmark** (`docs/cooc-memory-bounded.json`) | 50.000 sự kiện `oct_sample.csv` trên Redis `8.10.2` | 9.57 MB tổng RAM Redis (raw pairs 1.77 MB, counts 0.51 MB, sim 2.30 MB), `max_raw_pairs_in_hash = 301` (cap 500), **`keys_without_ttl = 0`** |
| **Offline image check** (`docker run --rm --network none recsys-streaming ...`) | Docker Engine `29.7.2`, không mạng | 11 JAR Kafka có sẵn trong `/opt/spark/jars/`, khởi động Spark driver không cần Maven |
| **Docker Compose E2E thật** (`Kafka 4.3.1 → Spark 3.5.1 → Redis 8.10.2 → FastAPI → Prometheus → Grafana`) | 25.000 sự kiện `oct_sample.csv` qua `replayer --speed 0` + `scripts/check_stack.py` | **14 ok, 0 failures** (1 warning do chưa nạp batch): `24,994` sự kiện áp dụng, `6` trùng bị lọc, **`stream_kafka_consumer_lag = 0`** trên cả 6 partitions, `stream_recovery_blocked = 0`, `7,397` key `rt:cooc:*` với **`keys_without_ttl = 0`**, chỉ **`14` active trend windows** sau 3 giờ event-time replay, API `/recommend` 15–16 ms, `/trending` 11 ms, Prometheus scrape đủ 3 targets (`api`, `speed-layer`, `prometheus`) |
| Kiểm tra tĩnh & Merged Compose | `compileall` + `git diff --check` + `docker compose --profile lake -f compose.base -f compose.batch -f compose.stream config` | Đạt 100% (27 panels Grafana) |
