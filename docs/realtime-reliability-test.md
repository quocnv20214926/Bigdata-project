# Real-time Upgrade and Batch Compatibility: Verification (2026-12-11)

## Design decisions: the six improvements

1. **Three-phase pipeline keyed by partition (race condition and write amplification; `streaming/main.py`, `sinks/cooc.py`, `sinks/products.py`)**:
   - **Phase 1 (partitioned by `user_id`)**: writes `user:recent`, `user:bought` (idempotent), updates `rt:sess:*` and extracts the local `(cnt, pair)` deltas.
   - **Phase 2A (`(day, product_id)`)**: sums the `cnt` deltas in Spark and writes `rt:cooc:cnt:{YYYYMMDD}` once, so every denominator is consistent before any similarity is computed.
   - **Phase 2B (partitioned by `product_id`)**: aggregates the pair deltas, updates `rt:cooc:pair:{YYYYMMDD}:{pid}` and calls `refresh_similarity` **exactly once per product per micro-batch**; writes `rt:prod:{pid}` once per product with `max_by(epoch)`.
   - **Phase 3 (partitioned by `user_id`, reusing the Phase 1 shuffle)**: runs `update_realtime` after a stage barrier, so it always reads the latest `sim:cooc`.
2. **Delivery guarantee and safe fail-stop (task retries and crash loops; `streaming/main.py`, `streaming/recovery.py`, `infra/compose.stream.yml`)**:
   - `spark.task.maxFailures=1` and `spark.speculation=false`, so Spark never retries a task and silently double-counts on the non-idempotent sinks (`HINCRBY`, `ZINCRBY`, `rec:rt`).
   - `begin_events_batch` uses an atomic Redis `WATCH`/`MULTI` transaction; when it finds a half-applied batch it sets `events_recovery_blocked=1` in `rt:meta:stream` (exported as the Prometheus metric `stream_recovery_blocked`) and stops. Docker Compose uses `restart: on-failure:3`, so the job cannot enter an endless crash loop.
3. **Bounded Redis memory, compatible with `volatile-lru` (unbounded state; `streaming/sinks/cooc.py`)**:
   - Raw state moved to **daily event-time buckets** (`rt:cooc:cnt:{YYYYMMDD}`, `rt:cooc:pair:{YYYYMMDD}:{pid}`) over a sliding window `COOC_HORIZON_DAYS=7`; every key has a TTL (8 days) and old buckets are removed with `UNLINK` by event time (`evict_old_buckets`).
   - The raw hash of one product per day is capped by `COOC_MAX_RAW_PAIRS=500` (pruned when it passes twice the cap), so `HGETALL` stays fast, never blocks Redis serving, and protects Pair 1's `validate` step (< 95 % of maxmemory).
4. **Event-time trending and fewer Spark jobs (`streaming/sinks/trending.py`, `streaming/main.py`)**:
   - Internal windows are evicted by **event time** (`rt:trend:active_windows`, at most about 14 windows instead of growing during `--speed 60` / `--speed 0` replays).
   - Edge case of `publish()` fixed: a late event that touches the window being published republishes it; a category absent from the new window is removed from `trend:cat:{c}` with `UNLINK`, so the API falls back cleanly to `pop:cat:{c}`.
   - Batch statistics gathered in one `agg` action, and trending in a single `mapPartitions`.
5. **Offline Docker image and environment isolated from the batch layer (`streaming/Dockerfile`, `infra/compose.stream.yml`, `.env.example`)**:
   - The 11 jars of `spark-sql-kafka-0-10_2.12:3.5.1` are downloaded into `/opt/spark/jars/` at `docker build` time (`RUN`).
   - A separate variable `STREAM_DRIVER_MEMORY=2g` (fully independent of `SPARK_DRIVER_MEMORY`, default `8g` in `batch/spark_session.py`, when `.env` is loaded by `scripts/load-env.ps1`).
6. **Prometheus-style observability and decoupled metadata (`streaming/monitoring/`, `infra/monitoring/make_dashboard.py`, `serving/app/redis_repository.py`, `batch/redis_loader.py`)**:
   - The six `*_total` metrics are now `CounterMetricFamily`; new metrics `stream_recovery_blocked`, `stream_kafka_committed_offset` (from Spark's `sources[].endOffset`) and **`stream_kafka_consumer_lag` per partition**.
   - The background `KeyCounter` SCAN is throttled (`count=500`, 5 ms pause, every 120 s); a `batch:prod:{pid}` fallback (30-day TTL, so it does not use the batch layer's 1 GiB non-TTL budget) in `RedisRepository` and `batch/redis_loader.py`.

## Verification results (2026-12-11)

| Check | Environment | Result |
|---|---|---|
| Pair 2 unit tests (`ingestion`, `serving`, `streaming`, `ui`) | Windows + JDK `17.0.21.1` (`.venv`) | **67 passed**, 0 failed |
| Pair 1 full tests (`batch/tests`, `evaluation/tests`) | Linux, Spark 3.5.1 + Redis `8.10.2` (DB 15) | All of `batch/tests` and `evaluation/tests` pass, fully compatible |
| Spark E2E pipeline (`streaming/tests/test_pipeline.py`) | Linux container `recsys-streaming` + Redis `8.10.2` | **2 passed**: dedup, 3-phase co-occurrence, trending, restart without double counting, TTL > 0 |
| **Real Spark process crash and rebuild** (`streaming/tests/test_real_crash.py`) | 3 real Spark processes (`os._exit(1)` in the middle of a batch) + Redis `8.10.2` | **1 passed**: crash in Phase 2 → the restart is blocked by fail-stop (`events_recovery_blocked=1`, the count stays 2 instead of 4) → `reset_speed` keeps `rec:batch` → a clean replay matches 100 % |
| **Bounded co-occurrence memory benchmark** (`docs/cooc-memory-bounded.json`) | 50,000 events of `oct_sample.csv` on Redis `8.10.2` | 9.57 MB of Redis memory in total (raw pairs 1.77 MB, counts 0.51 MB, similarity 2.30 MB), `max_raw_pairs_in_hash = 301` (cap 500), **`keys_without_ttl = 0`** |
| **Offline image check** (`docker run --rm --network none recsys-streaming ...`) | Docker Engine `29.7.2`, no network | The 11 Kafka jars are in `/opt/spark/jars/`; the Spark driver starts without Maven |
| **Real Docker Compose E2E** (`Kafka 4.3.1 → Spark 3.5.1 → Redis 8.10.2 → FastAPI → Prometheus → Grafana`) | 25,000 events of `oct_sample.csv` with `replayer --speed 0` + `scripts/check_stack.py` | **14 ok, 0 failures** (1 warning: batch not loaded): `24,994` events applied, `6` duplicates dropped, **`stream_kafka_consumer_lag = 0`** on all 6 partitions, `stream_recovery_blocked = 0`, `7,397` `rt:cooc:*` keys with **`keys_without_ttl = 0`**, only **`14`** active trend windows after 3 hours of event-time replay, API `/recommend` 15–16 ms, `/trending` 11 ms, Prometheus scrapes all 3 targets (`api`, `speed-layer`, `prometheus`) |
| Static checks and merged Compose | `compileall` + `git diff --check` + `docker compose --profile lake -f compose.base -f compose.batch -f compose.stream config` | Pass (27 Grafana panels) |
