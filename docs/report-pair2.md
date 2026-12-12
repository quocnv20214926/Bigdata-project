# Final Report, Pair 2 Sections: Speed Layer, Serving, UI, Lambda vs Kappa

Sections of the final report written by Pair 2 (week 9). Every number comes from
the weekly reports (`docs/week-02.md` to `docs/week-08.md`) and the result files
in `docs/`. Pair 1 covers the data, the batch layer and its evaluation.

## 1. Speed layer

### 1.1 Ingestion: the Event Replayer

The dataset is historical, so a replayer (`ingestion/replayer.py`) turns the raw
CSV into a live stream: each row becomes a `common.schemas.Event`, sent to the
Kafka topic `events` (6 partitions, KRaft, one broker) as JSON with key
`user_id`. The key keeps each user's events in one partition, in order. Pacing
keeps the gaps between events: `--speed 60` plays one hour of data per minute,
`--speed 0` as fast as possible. Pair 2 reads the raw CSV directly, so it never
waits for Pair 1's ETL (decoupling rule 1).

### 1.2 Streaming job (1 unified query, 3-phase `foreachBatch`)

`streaming/main.py` runs **one** deduplicated Spark Structured Streaming query (`events`) on Kafka so that recommendations and trending share the exact same event-time watermark (`10 minutes`) and exact-duplicate filter (`dropDuplicatesWithinWatermark` on `(user_id, product_id, event_type, event_time, user_session)`). State (Kafka offsets, dedup state) is checkpointed in **RocksDB** (`RocksDBStateStoreProvider`) to avoid JVM heap pressure.

To eliminate cross-partition race conditions and write amplification on hot products, each micro-batch (trigger `2 s`, `≤ 50,000` offsets) executes a **partition-aligned 3-phase `foreachBatch` DAG** after a single-pass stats aggregation:

| Phase | Partition key | Processing & Output (Redis) |
|---|---|---|
| **Phase 1** | `user_id` (sorted by `epoch`) | Write idempotent `user:recent`, `user:bought` (`sinks/user_state.py`); update `rt:sess:*` and extract local `(cnt, pair)` co-occurrence deltas (`sinks/cooc.py`) without writing shared product hashes |
| **Phase 2A** | `(day, product_id)` | Reduce all item count increments in Spark and apply `rt:cooc:cnt:{YYYYMMDD}` once so denominators are 100 % consistent across all neighbours; evict expired daily buckets in event time |
| **Phase 2B** | `product_id` | Reduce pair deltas, repartition by `product_id`, update `rt:cooc:pair:{YYYYMMDD}:{pid}` and refresh each `sim:cooc:{pid}` **exactly once per micro-batch**; write latest-epoch product metadata `rt:prod:{pid}` once per product |
| **Phase 3** | `user_id` (reuses Phase 1 shuffle) | After the Spark stage barrier, propagate `rec:rt:{user_id}` (`sinks/realtime.py`) reading 100 % fresh `sim:cooc` from Phase 2B |
| **Trending** | 1 h window / 5 min slide | Single-pass `mapPartitions` writes increments (`ZINCRBY`) to internal windows, publishes `trend:cat:*` and `trend:global` (republishing the active window on late events within watermark, and `UNLINK`ing dropped categories), and **evicts expired internal windows in event time** (`rt:trend:active_windows`) |

**Delivery guarantees & failure recovery (fail-stop).** While `user:recent` and `user:bought` are idempotent (`ZADD` with stable members / `GT`), co-occurrence increments, `rec:rt`, and windowed trending increments are not. To prevent silent double-counting:
- Spark is configured with `spark.task.maxFailures=1` and `spark.speculation=false`, preventing executor task retries from re-applying partial increments silently.
- Before writing sinks, `streaming/recovery.py` atomically checks `rt:meta:last_batch:{query_id}` and sets `rt:meta:active_batch:{query_id}` via Redis `WATCH`/`MULTI`. If the process crashes mid-batch, restart stops immediately (fail-stop), sets `events_recovery_blocked=1` (exposed as Prometheus gauge `stream_recovery_blocked`), and Docker uses `restart: on-failure:3` to avoid an infinite crash loop.
- An operator runs `python -m streaming.reset_speed --execute --confirm REBUILD_SPEED_ONLY` (preserving all Pair 1 batch keys), clears the Spark checkpoint, and replays from Kafka. Verified by a real-process crash/recovery test (`streaming/tests/test_real_crash.py`).

### 1.3 Session co-occurrence (`sim:cooc`) and bounded Redis memory

For each session, the last 10 distinct products are kept (`rt:sess:{session}`, TTL 2 h). When a product *i* enters the window, `cnt(i)` and `cooc(i, j)` for every *j* already there are incremented; `sim(i, j) = cooc(i, j) / sqrt(cnt(i) · cnt(j))`, top 50 per product. It captures new products immediately and needs no batch layer (decoupling rule 2).

To remain compatible with Redis `maxmemory 2gb` + `volatile-lru` and avoid blocking single-threaded Redis with unbounded `HGETALL`:
- Raw counts and pairs are stored in **event-time daily buckets** (`rt:cooc:cnt:{YYYYMMDD}`, `rt:cooc:pair:{YYYYMMDD}:{pid}`) over a sliding `COOC_HORIZON_DAYS=7` horizon, all carrying a finite TTL (`8 days`) and actively evicted in event time when the stream clock advances. Numerator and denominator always cover the exact same horizon, with **0 non-TTL speed keys**.
- Each per-day pair hash is capped at `COOC_MAX_RAW_PAIRS=500` (pruning tail counts once a hash exceeds 2× the cap), keeping `HGETALL` bounded and protecting `/recommend` serving latency.

### 1.4 Real-time scores (`rec:rt`)

For an event of type *e* (weight view 1, cart 3, purchase 5) on product *i*:
`rt[j] += w_e · sim(i, j) · exp(−λ · Δt)` for the top 20 neighbours *j* of *i*,
λ = ln 2 / half-life. Scores are stored already decayed to the user's newest
event (`rt:rect:{user_id}`), so the ranking never depends on when it is read and the API does no
decay. Since week 8 the neighbours can come from `sim:cooc`, `sim:item` or both
(`RT_SIMILARITY`), and the half-life is 5 minutes.

### 1.5 Results

| Measure | Result | Source |
|---|---|---|
| Event to updated recommendations | 2.5–2.9 s (trigger 2 s) | week 6 |
| Users with `rec:rt` after the October sample | 35,712 of 38,440 active users (92.9 %) | week 5 |
| Bounded `rt:cooc` state on 50,000 October events (`COOC_HORIZON_DAYS=7`, cap 500) | 9.57 MB total Redis RAM, max 301 pairs/hash, **0 keys without TTL** | `docs/cooc-memory-bounded.json` |
| End-to-end Docker Compose stack (`Kafka 4.3.1 → Spark 3.5.1 → Redis 8.10.2 → FastAPI → Prometheus/Grafana`) | 25,000 events replayed → 24,994 applied, 6 exact duplicates dropped, exact lag = 0 on all 6 partitions, 14 active trend windows after 3 h event-time replay, `/recommend` 15–16 ms, offline-baked streaming image | `docs/realtime-reliability-test.md` |
| Next item, HR@10 of `/recommend` (speed layer + fallback) | 0.196, against 0.040 for global trending and 0.160 for trending in the user's category | week 7 |
| Products the user has never touched, NDCG@10 (Pair 1's replay of 11-16) | speed only 0.1351, ALS 0.0454, Popularity 0.0396 | week 8 |

The speed layer is what finds the *next new* product: three times ALS on
products the user has never touched. On carts, 98 % of the products are already
in the user's recent views, and the batch list remains the best ranking
(week 8, Pair 1).

## 2. Serving layer

### 2.1 API

FastAPI (`serving/app/`), contract in `common/models.py`:
`/recommend/{user_id}`, `/similar/{product_id}`, `/trending[/{category_id}]`,
`/health`, plus `/metrics` for Prometheus. Routes only call a repository:
`MockRepository` (week 2, so the UI and Pair 1 could work against the frozen API
spec) or `RedisRepository` (week 5).

`/recommend` in Redis mode:

1. read `rec:batch` (top 50) and `rec:rt` (top 100);
2. `common.scoring.merge_scores`: min-max normalisation, `alpha · batch + (1 − alpha) · rt`,
   alpha = 0.1 (week 8); without one layer, the other gets full weight;
3. remove purchased products (`user:bought`);
4. fill short lists from `trend:cat` of the last viewed category, then
   `trend:global`, then `pop:global` (decoupling rule 3, graceful degradation);
5. add category, brand and price from `rt:prod:{product_id}` (falling back to optional `batch:prod:{product_id}` when running batch-only).

Every item carries its source (`batch`, `realtime`, `both`, `trending`,
`popular`). A Redis failure returns a clear 503.

### 2.2 Latency

Locust, real ids from Redis, 70 % `/recommend`, 10 % unknown users (fallback
path), API with 2 workers on a 2-core machine shared with Redis and Locust (week 6):

| Target | Achieved | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| 500 requests/s | 497 /s | 12 ms | 24 ms | 31 ms |
| 1,000 requests/s | 961 /s | 24 ms | 62 ms | 82 ms |

The plan's target, p95 < 100 ms at 500–1,000 requests/s, is met. A request costs
the API about 2 ms; the saturation point is about 1,050 requests/s on that machine.

## 3. User interface and monitoring

Streamlit (`ui/`), three pages:

1. **Recommendations**: stream status, a user's recent activity, recommendations
   with their source; *Send view / cart / purchase* publishes an event to Kafka
   (same contract as the replayer), waits until the speed layer has processed it
   and shows the new list with new products marked.
2. **Trending & similar**: trending by category (1 h of event time), similar products.
3. **Evaluation**: speed-only replay, similarity ablation, Pair 1's batch results, load test.

Simulated events are stamped just after the *stream clock* (the newest event time
processed), not with today's date: a 2026 timestamp in a 2019 replay would move the
watermark years ahead and decay every real-time score to zero.

Monitoring: Prometheus scrapes the API (requests, latency histogram, recommendation
sources) and a speed-layer exporter (`streaming/monitoring/exporter.py`) exposing proper Prometheus `Counter` totals, exact per-partition Kafka consumer lag (`stream_kafka_consumer_lag = high_watermark − committed_offset` parsed from Spark progress `endOffset`), fail-stop recovery status (`stream_recovery_blocked`), batch p95 Kafka-to-Redis latency, and throttled Redis memory/key metrics. Grafana shows one provisioned 27-panel dashboard (`infra/monitoring/make_dashboard.py`). Kafka UI and the Spark UI cover topics and query progress. The streaming Docker image pre-bakes all Spark–Kafka connector JARs at build time (`streaming/Dockerfile`) so containers start fully offline with explicit `--driver-memory 2g`.

## 4. Lambda vs Kappa

| | Lambda (this project) | Kappa |
|---|---|---|
| Idea | Batch layer recomputes long-term models nightly; speed layer handles recent events; serving merges | One streaming pipeline; reprocessing = replaying the log |
| Long-term model (implicit ALS on 46 days, 39.6 M interactions) | Natural: one nightly Spark job (21 min, week 10) | Needs incremental matrix factorisation or periodic retraining *inside* the stream, i.e. a batch job in disguise |
| Short-term intent | Speed layer, seconds | Same |
| Code bases | Two (batch and speed), kept consistent through `common/` (one scoring module, frozen contracts) | One |
| Failure isolation | Each layer degrades alone: no `rec:batch` → real-time + trending; no speed layer → batch only | A pipeline failure stops everything |
| Team fit | Two pairs, each with a complete pipeline (only two dependency points) | One shared pipeline |

Why Lambda here: the heavy model (ALS) needs the full history and fits batch
processing; the speed layer only needs light, incremental logic (counts, decayed
sums, windows). The evaluation supports keeping both: ALS is best for the user's
long-term taste and for carts (NDCG@10 0.128 batch only), the speed layer for the
next new product (0.135 vs 0.045). The cost is two code bases; the risk of drift
is controlled by the shared contracts and by evaluating the production code
itself (the Pair 2 replay runs the streaming sinks and the API repository).

A Kappa variant of this system would keep Kafka as the source of truth with a long
retention, compute `sim:cooc`, `rec:rt` and trending exactly as now, and replace
ALS by a periodically retrained model fed from the same topic; the nightly job
would become a scheduled replay, which in practice is the batch layer again.

## 5. Behaviour at scale (after week 10)

`docs/scale-test-speed.md`: 4 million real events (3.2 days of October) through the
production streaming job on one 2-core machine.

| Measure | Result |
|---|---|
| Throughput | 2,678 events/s on average (186 × real time; October averages 16 events/s) |
| Micro-batch of 50,000 events | 13 s at the start, about 20 s after 3 M events |
| Cost per micro-batch | about 2.7 s fixed + 0.24 ms per event: 1,760 /s with 10,000-event batches, 5,000 /s with 200,000 |
| Shuffle partitions on 2 cores | 6 best (3,458 /s), 2 → 3,173 /s, 12 → 2,761 /s |
| Redis after 4 M events | 1,377 MB, 2.87 M keys; per-user and session keys are 1.9 M of them |

Memory, not throughput, is the first limit: per-user keys expire by wall-clock TTLs,
so a fast replay keeps every user replayed; with Docker's 2 GB Redis a full-speed
replay reaches `maxmemory` after about 6.5–7 M events and `volatile-lru` starts evicting
speed-layer keys (batch keys have no TTL and are safe).

## 6. Limits and future work

- One 2-core machine; Kafka has one broker and Spark runs in local mode. The scale
  test used a file source; the Docker version with Kafka is `scripts/scale-test.ps1`.
- Per-user state (`user:recent`, `rec:rt`, `rt:sess`) is bounded by wall-clock TTLs
  only; event-time expiry, as for the co-occurrence buckets, would bound it during replays.
- The Pair 2 replay evaluation processes about 500 events/s (the real sinks, one
  micro-batch at a time); full-day runs take about an hour.
- `sim:cooc` is noisy for rarely viewed products; products without co-views get
  no `rec:rt` (5 % of the targets, served by the fallback).
- A "recently viewed" row would serve the cart case directly (98 % of carts follow
  a view of the same product); it needs an API contract change agreed by both pairs.
- No authentication or rate limiting on the API; Kafka is not secured.
