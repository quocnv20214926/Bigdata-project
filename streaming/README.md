# Pair 2 – Spark Streaming

Pipeline: Kafka topic `events` → Spark Structured Streaming → Redis.

One `events` query supplies both recommendations and trending (`main.py`):

| Query | Steps | Redis keys | Week |
|---|---|---|---|
| `events` | parse → validate → watermark + dedup → `foreachBatch` | `user:recent`, `user:bought` (`sinks/user_state.py`) | 3 |
| | | `rt:prod:*` product attributes (`sinks/products.py`) | 5 |
| | | `sim:cooc` (`sinks/cooc.py`) | 4 |
| | | `rec:rt`, after `sim:cooc` so it uses the fresh similarities (`sinks/realtime.py`) | 5 |
| `events` | Same deduplicated rows → 1 h windows sliding every 5 min → incremental Redis totals | `trend:cat`, `trend:global` (`sinks/trending.py`) | 4 |

Redis writes run on the executors (`foreachPartition`); the driver only
coordinates. The query checkpoint is under `CHECKPOINT_LOCATION/events`.

## Files

| File | Purpose |
|---|---|
| `main.py` | Configuration, Spark session, source, deduplicated query, batch guard, progress in `rt:meta:stream` |
| `parsing.py` | JSON → typed columns (`event_ts`, `epoch`), validation, watermark + dedup, event weights |
| `sinks/user_state.py` | `user:recent`, `user:bought` |
| `sinks/cooc.py` | Session co-occurrence counts and `sim:cooc` |
| `sinks/trending.py` | Per-window totals and publication of the current hour to `trend:*` |
| `sinks/realtime.py` | `rec:rt`: score propagation through `sim:cooc` with time decay |
| `sinks/products.py` | `rt:prod:*`: category, brand, price of each product (read by the API) |
| `redis_conn.py` | One Redis client per Python worker |
| `monitoring/exporter.py` | Prometheus exporter: stream progress, Kafka end offsets, Redis memory and keys (week 7) |
| `benchmark/` | Scale test: sampler and report ([README](benchmark/README.md), results in `docs/scale-test-speed.md`) |
| `evaluation/replay_eval.py` | Speed-only offline evaluation: replay through these sinks, next-item Hit Rate (week 7) |
| `tests/` | Unit tests, file-source Spark test, opt-in real Kafka → Spark → Redis test |

## Configuration

Environment variables (defaults in brackets): `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC_EVENTS`,
`REDIS_HOST`, `REDIS_PORT`, `REDIS_DB`, `STARTING_OFFSETS` [earliest],
`MAX_OFFSETS_PER_TRIGGER` [50000], `TRIGGER_SECONDS` [5],
`CHECKPOINT_LOCATION` [/checkpoints/pair2], `EVENT_WATERMARK` [10 minutes],
`TREND_WINDOW` [1 hour], `TREND_SLIDE` [5 minutes], `SHUFFLE_PARTITIONS` [6],
`COOC_HORIZON_DAYS` [7], `COOC_MAX_RAW_PAIRS` [500], `STREAM_DRIVER_MEMORY` [2g],
`STREAM_SOURCE` [kafka] (`file` reads JSON lines from `INPUT_DIR`, for development),
`AVAILABLE_NOW` [0] (`1` processes what exists, then stops).

## Run

```powershell
docker compose -f infra/compose.base.yml -f infra/compose.stream.yml up -d --build
docker compose -f infra/compose.base.yml -f infra/compose.stream.yml logs -f streaming
docker exec redis redis-cli HGETALL rt:meta:stream
```

The log prints one line per micro-batch, e.g. `events batch=3 rows=49933 ...`.
Trending progress is recorded in `rt:meta:stream` by the same query.

Without Kafka (Linux, macOS or WSL; Java 17+):

```bash
python -m ingestion.replayer --file data/sample/oct_sample.csv --dry-run --speed 0 > data/stream_in/part-0.json
PYTHONPATH=. STREAM_SOURCE=file INPUT_DIR=data/stream_in CHECKPOINT_LOCATION=checkpoints/pair2 \
  AVAILABLE_NOW=1 spark-submit streaming/main.py
```

Tests: `python -m pytest streaming/tests -q` (the file-source end-to-end test
needs PySpark, Java and `redis-server`; it is skipped otherwise).

The Kafka integration test also needs a running broker, `KAFKA_TEST_BOOTSTRAP`,
`REDIS_SERVER_BIN`, and an absolute `SPARK_KAFKA_IVY` cache path. It creates and
removes a temporary topic. Spark 3.5.1 needs the
`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` connector.

Replaying from the beginning needs both fresh checkpoints and a clean speed
layer in Redis. Use `python -m streaming.reset_speed` to preview Pair 2 keys,
then `python -m streaming.reset_speed --execute --confirm REBUILD_SPEED_ONLY`
while the streaming job is stopped. Batch keys are left intact. Remove the
checkpoint volume separately before restarting the job. Kafka must still hold
the events being replayed. This reset is required when upgrading from the old
two-query trending implementation because its Redis window totals used a
different update rule.

## Redis contract

| Key | Type | Value | TTL |
|---|---|---|---|
| `user:recent:{user_id}` | ZSET | `product_id\|event_type\|epoch` → epoch, 20 newest (read with `ZREVRANGE`) | 24 h |
| `user:bought:{user_id}` | ZSET | product_id → latest purchase epoch (test with `ZSCORE`) | 30 days |
| `sim:cooc:{product_id}` | ZSET | top 50 product_id → co-occurrence similarity in [0, 1] | 7 days |
| `trend:cat:{category_id}`, `trend:global` | ZSET | top 100 product_id → weighted count in the last hour (view 1, cart 3, purchase 5) | 1 h |
| `rec:rt:{user_id}` | ZSET | top 100 product_id → real-time score, decayed to the user's newest event | 6 h |

`user:recent` and `user:bought` are ZSETs as in contract 1.1.0 (branch
`hien/contract-redis-zset`, not merged into `master` yet).

**`sim:cooc`.** Per session, the last 10 distinct products are kept. When a
product *i* enters that window, `cnt(i) += 1` and `cooc(i, j) += 1` for every
product *j* already in it; a product viewed again while still in the window
only moves to the front. Similarity = `cooc(i, j) / sqrt(cnt(i) · cnt(j))`
(`common.scoring.cooc_similarity`), clipped at 1.

**`rec:rt`.** For an event of type *e* on product *i*:
`rt[j] += w_e · sim(i, j) · exp(−λ·Δt)` for the top 20 neighbours *j* in
`sim:cooc:{i}` (or `sim:item` / both, `RT_SIMILARITY`), half-life 5 minutes (`RT_HALF_LIFE_SECONDS`; `common.scoring.propagate`, `time_decay`).
Stored scores are decayed to the user's newest event (`rt:rect:{user_id}`); a newer
event first multiplies them by `exp(−λ·Δt)`. All scores of a user decay by the same
factor, so the ranking does not depend on the reading time and the API needs no
decay (it min-max normalises before merging).

**`trend:*`.** The current hour is the sliding window that ends at the first
5-minute boundary after the newest event time. Every deduplicated event enters
up to 12 overlapping windows. Per-window Redis ZSETs accumulate increments
from each completed micro-batch; internal windows are tracked in
`rt:trend:active_windows` and **evicted in event time** once older than the
watermark horizon (with a 24 h wall-clock TTL as a safety net). The public
trend keys retain only top 100. Late events within the watermark that touch the
currently published window trigger a republish; categories that drop out on
window rollover are `UNLINK`ed so the API falls back cleanly to `pop:cat:*`.

Internal keys (Pair 2 only, `rt:` prefix): `rt:sess:*` (TTL 2 h),
`rt:cooc:cnt:{YYYYMMDD}` and `rt:cooc:pair:{YYYYMMDD}:{pid}` (daily event-time
buckets over `COOC_HORIZON_DAYS=7`, TTL 8 days, capped at `COOC_MAX_RAW_PAIRS=500`,
evicted in event time via `rt:cooc:active_days` and `rt:cooc:day_prods:{YYYYMMDD}`),
`rt:trend:*`, `rt:prod:*` (HASH category_id, category_code, brand, price; TTL 30 days),
`rt:rect:*`, `rt:meta:stream`, `rt:meta:kafka_offsets`, `rt:meta:last_batch:*`,
`rt:meta:active_batch:*`, `rt:meta:batch_rows:*` (24 h), and
`rt:meta:last_progress:*`. Every internal speed-layer key carries a finite TTL
compatible with Redis `volatile-lru` (`0` non-TTL keys).

## Delivery guarantees

- `user:*` uses stable ZSET members (idempotent). Co-occurrence counters, `rec:rt`,
  and incremented trending windows are not idempotent.
- Spark runs with `spark.task.maxFailures=1` and `spark.speculation=false` so a
  transient task failure cannot silently retry and double-count a partition.
- Each micro-batch is guarded atomically (`WATCH`/`MULTI` in `streaming/recovery.py`)
  by `rt:meta:last_batch:{query_id}` and `rt:meta:active_batch:{query_id}`. On a
  mid-batch crash, restart stops (fail-stop), sets `events_recovery_blocked=1`
  (Prometheus gauge `stream_recovery_blocked`), and Docker bounds retries with
  `restart: on-failure:3`. Clear Pair 2 keys with `streaming.reset_speed`, remove
  the checkpoint volume, and replay retained Kafka events.
- Verified with a real Spark subprocess crash test (`streaming/tests/test_real_crash.py`).

Memory measurement: `python -m streaming.measure_cooc_memory --file
data/sample/oct_sample.csv --redis-port 6399 --flush --limit 50000 --step 10000`
measured 9.57 MB total Redis memory at 50,000 events (`docs/cooc-memory-bounded.json`):
raw pair hashes 1.77 MB, daily item counts 0.51 MB, published similarities 2.30 MB,
`max_raw_pairs_in_hash = 301` (cap 500), and **`keys_without_ttl = 0`**.

## Monitoring (week 7)

`monitoring/exporter.py` runs as the `stream-exporter` service and exposes on
port 9108, for Prometheus:

| Metric | Source |
|---|---|
| `stream_events_total`, `stream_input_events_total`, `stream_filtered_events_total`, `stream_invalid_events_total`, `stream_duplicate_events_total`, `stream_late_events_total` (**Counters**) | `rt:meta:stream` (written after each micro-batch and by `ProgressListener`) |
| `stream_recovery_blocked` | `1` when fail-stop `active_batch` guard blocked restart, `0` otherwise |
| `stream_batch_rows{query}`, `stream_batch_duration_seconds{query}`, `stream_batch_id{query}`, `stream_last_batch_timestamp_seconds{query}` | `rt:meta:stream` |
| `stream_kafka_to_redis_p95_seconds` | Approximate batch p95 from Kafka record timestamp to completion of Redis sink writes; absent in file-source mode |
| `stream_event_time_seconds` (stream clock), `stream_trending_window_end_seconds` | `rt:meta:stream` |
| `kafka_topic_end_offset{topic,partition}`, `stream_kafka_committed_offset{topic,partition}`, `stream_kafka_consumer_lag{topic,partition}` | Exact per-partition lag = `max(0, high_watermark − committed_offset)` from Kafka + Spark `endOffset` (`rt:meta:kafka_offsets`) |
| `redis_used_memory_bytes`, `redis_keys`, `redis_keys_by_prefix{prefix}`, `redis_ops_per_second` | Redis `INFO`, `DBSIZE`, throttled `SCAN` (`count=500`, 5 ms pause, every 120 s) |

Grafana (http://localhost:3000, admin / admin) opens on the provisioned
dashboard "Recommender: real-time pipeline and API" (`infra/monitoring/`).
Spark's own view of the queries stays in the Spark UI (http://localhost:4040,
tab *Structured Streaming*); topics, partitions and messages in Kafka UI
(http://localhost:8085).

## Speed-only evaluation (week 7)

```bash
redis-server --port 6390 --save ""          # a dedicated Redis: its database is emptied
python -m streaming.evaluation.replay_eval --file data/raw/2019-Oct.csv \
    --warmup-until 2019-10-02T00:00:00Z --end 2019-10-02T12:00:00Z --sample 0.25 \
    --redis-port 6390 --json docs/eval-pair2-week07.json
```

The events are replayed in event-time order through the sinks above (the same
code as the streaming job), grouped in micro-batches of `--batch-seconds` (60 s)
of event time, and the lists are read with the API's `RedisRepository`. For each
target event (a user's next product, different from the previous one), the lists
come from the state before the micro-batch of the event. Methods: `trending`,
`trending_cat`, `cooc_last` (neighbours of the last product only), `rec_rt`, `api`
(what `/recommend` returns without `rec:batch`). `--half-life` and `--neighbours`
change the `rec:rt` parameters. Results: `docs/week-07.md`.

