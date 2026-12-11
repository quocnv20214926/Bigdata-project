"""Speed layer: Spark Structured Streaming, Kafka -> Redis (Pair 2).

One deduplicated streaming query feeds all speed-layer sinks through a
partition-aligned 3-phase foreachBatch pipeline:

  events  parse -> validate -> watermark + dedup -> foreachBatch
            Phase 1 (by user_id):
              - user:recent, user:bought          (sinks/user_state.py, idempotent)
              - rt:sess + local (cnt, pair) delta extraction (sinks/cooc.py)
            Phase 2 (by product_id):
              - rt:prod:* latest attributes       (sinks/products.py)
              - rt:cooc:cnt:{YYYYMMDD} & pair buckets + single-pass sim:cooc refresh
            Phase 3 (by user_id, after stage barrier):
              - rec:rt score propagation          (sinks/realtime.py, sees 100% fresh sim:cooc)
            Trending (single-pass mapPartitions + event-time eviction):
              - 1 h sliding / 5 min slide -> trend:cat:*, trend:global (sinks/trending.py)

Fault-tolerance settings:
  - spark.task.maxFailures=1 and spark.speculation=false prevent Spark from
    silently retrying a partially written non-idempotent partition.
  - streaming/recovery.py guards batch entry atomically (WATCH/MULTI) and
    flags events_recovery_blocked=1 in rt:meta:stream on partial crash.

Environment variables (defaults in brackets):
  STREAM_SOURCE [kafka]  kafka, or file = JSON lines in INPUT_DIR (dev/tests)
  KAFKA_BOOTSTRAP, KAFKA_TOPIC_EVENTS, REDIS_HOST, REDIS_PORT, REDIS_DB
  STARTING_OFFSETS [earliest]   MAX_OFFSETS_PER_TRIGGER [50000]
  TRIGGER_SECONDS [5]           CHECKPOINT_LOCATION [/checkpoints/pair2]
  EVENT_WATERMARK [10 minutes]  TREND_WINDOW [1 hour]  TREND_SLIDE [5 minutes]
  SHUFFLE_PARTITIONS [6]        AVAILABLE_NOW [0]  (1 = process what exists, then stop)
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from operator import add
from types import SimpleNamespace

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import settings
from common.weights import event_weight
from streaming.parsing import parse_events, valid_events, with_watermark_and_dedup, with_weight
from streaming.recovery import active_batch_key, batch_rows_key, begin_events_batch, last_batch_key
from streaming.redis_conn import get_redis
from streaming.sinks.cooc import (
    active_day_buckets,
    apply_count_deltas,
    apply_product_pair_deltas_and_refresh,
    day_bucket_of,
    evict_old_buckets,
    extract_session_deltas,
)
from streaming.sinks.products import write_products
from streaming.sinks.realtime import update_realtime
from streaming.sinks.trending import (
    current_window_end,
    duration_seconds,
    evict_expired_windows,
    publish,
    write_window_increments,
)
from streaming.sinks.user_state import write_user_state

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("pair2-streaming")

META_STREAM = "rt:meta:stream"   # progress of the events query and its sinks


@dataclass
class Config:
    source: str = field(default_factory=lambda: os.getenv("STREAM_SOURCE", "kafka"))
    input_dir: str = field(default_factory=lambda: os.getenv("INPUT_DIR", "data/stream_in"))
    kafka_bootstrap: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP", settings.kafka_bootstrap))
    topic: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC_EVENTS", settings.kafka_topic_events))
    starting_offsets: str = field(default_factory=lambda: os.getenv("STARTING_OFFSETS", "earliest"))
    max_offsets: int = field(default_factory=lambda: int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")))
    trigger_seconds: int = field(default_factory=lambda: int(os.getenv("TRIGGER_SECONDS", "5")))
    checkpoint: str = field(default_factory=lambda: os.getenv("CHECKPOINT_LOCATION", "/checkpoints/pair2"))
    watermark: str = field(default_factory=lambda: os.getenv("EVENT_WATERMARK", "10 minutes"))
    trend_window: str = field(default_factory=lambda: os.getenv("TREND_WINDOW", "1 hour"))
    trend_slide: str = field(default_factory=lambda: os.getenv("TREND_SLIDE", "5 minutes"))
    shuffle_partitions: int = field(default_factory=lambda: int(os.getenv("SHUFFLE_PARTITIONS", "6")))
    small_batch_rows: int = field(default_factory=lambda: int(os.getenv("SMALL_BATCH_ROWS", "2000")))
    available_now: bool = field(default_factory=lambda: os.getenv("AVAILABLE_NOW", "0") == "1")

    def checkpoint_for(self, query: str) -> str:
        return f"{self.checkpoint.rstrip('/')}/{query}"


def build_spark(cfg: Config) -> SparkSession:
    return (
        SparkSession.builder.appName("pair2-speed-layer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        # Prevent silent double-counting from Spark task retries or speculative
        # execution on non-idempotent Redis increments (fail-stop guarantee).
        .config("spark.task.maxFailures", "1")
        .config("spark.speculation", "false")
        .getOrCreate()
    )


def read_source(spark: SparkSession, cfg: Config) -> DataFrame:
    if cfg.source == "file":
        return spark.readStream.option("maxFilesPerTrigger", 1).text(cfg.input_dir)
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


# ---- Batch-id guard ---------------------------------------------------------

def read_query_id(checkpoint: str) -> str:
    """Spark writes {checkpoint}/metadata = {"id": ...} before the first batch.

    The id survives restarts and changes when the checkpoint is deleted,
    exactly like the batch ids it scopes.
    """
    path = checkpoint[len("file:"):] if checkpoint.startswith("file:") else checkpoint
    try:
        with open(os.path.join(path, "metadata"), encoding="utf-8") as f:
            return json.loads(f.readline())["id"]
    except (OSError, ValueError, KeyError):
        return "unknown"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---- Worker partition functions (top-level for clean PySpark serialization) -

def _phase1_user_partition(rows):
    """Phase 1 (user_id partition): write user_state, update rt:sess, yield cooc deltas."""
    rows = list(rows)
    if not rows:
        return
    r = get_redis()
    write_user_state(rows, r)
    cnt_deltas, pair_deltas = extract_session_deltas(rows, r)
    for (day, pid), delta in cnt_deltas.items():
        yield ("cnt", day, pid, delta)
    for (day, lo, hi), delta in pair_deltas.items():
        yield ("pair", day, lo, hi, delta)


def _write_products_partition(rows) -> None:
    """Write deduplicated latest-epoch product metadata per product partition."""
    items = [
        SimpleNamespace(
            product_id=row.product_id,
            category_id=row.m.category_id,
            category_code=row.m.category_code,
            brand=row.m.brand,
            price=row.m.price,
            epoch=row.m.epoch,
        )
        for row in rows
    ]
    if items:
        write_products(items, get_redis())


def _make_phase2_product_writer(active_days: list[str]):
    def _write(rows) -> None:
        apply_product_pair_deltas_and_refresh(rows, get_redis(), active_days=active_days)
    return _write


def _phase3_realtime_partition(rows) -> None:
    """Phase 3 (user_id partition): propagate rec:rt after all sim:cooc refreshes finished."""
    rows = list(rows)
    if rows:
        update_realtime(rows, get_redis())


def _write_trend_partition(rows):
    """Write trending window increments and return (row_count, touched_window_ends)."""
    batch = list(rows)
    if not batch:
        yield (0, set())
        return
    written = write_window_increments(batch, get_redis())
    windows = {int(row.window_end) for row in batch}
    yield (written, windows)


# ---- Micro-batch coordinator ------------------------------------------------

def make_events_writer(cfg: Config):
    state = {"query_id": None}
    window_s = duration_seconds(cfg.trend_window)
    slide_s = duration_seconds(cfg.trend_slide)
    watermark_s = duration_seconds(cfg.watermark)

    def process(df: DataFrame, batch_id: int) -> None:
        r = get_redis()
        if state["query_id"] is None:
            state["query_id"] = read_query_id(cfg.checkpoint_for("events"))
        query_id = state["query_id"]
        if not begin_events_batch(r, query_id, batch_id):
            logger.info("events batch=%s already written, skipped", batch_id)
            return

        started = time.time()
        df = df.select(
            "user_id", "product_id", "event_type", "epoch", "event_ts", "kafka_ts",
            "user_session", "event_time", "category_id", "category_code", "brand", "price",
        ).persist()

        by_user = None
        deltas_rdd = None
        try:
            # Single-pass batch statistics (replaces separate df.count() + df.agg()).
            stats = df.agg(
                F.count(F.lit(1)).alias("rows"),
                F.max("event_time").alias("max_time"),
                F.max("epoch").alias("max_epoch"),
                F.expr("percentile_approx(unix_timestamp(kafka_ts), 0.05)").alias("kafka_p05"),
            ).first()
            rows = int(stats.rows or 0)
            max_time, max_epoch, kafka_p05 = stats.max_time, stats.max_epoch, stats.kafka_p05

            trend_rows = 0
            published = None
            trend_ms = 0

            if rows and rows <= cfg.small_batch_rows:
                # Fast path for small live batches (e.g. steady-state clicks / UI events):
                # single collect avoids 6 Spark shuffle stages (~4s overhead -> ~50ms)
                # while keeping the exact same 3-phase semantics and stage ordering.
                local_rows = sorted(df.collect(), key=lambda x: (int(x.user_id), int(x.epoch)))
                write_user_state(local_rows, r)
                cnt_deltas, pair_deltas = extract_session_deltas(local_rows, r)
                if cnt_deltas:
                    apply_count_deltas(cnt_deltas, r)
                current_day = day_bucket_of(max_epoch)
                evict_old_buckets(r, current_day=current_day)
                active_days = active_day_buckets(r, current_day=current_day)
                if pair_deltas:
                    directed = []
                    for (day, lo, hi), delta in pair_deltas.items():
                        directed.append((lo, day, hi, delta))
                        directed.append((hi, day, lo, delta))
                    apply_product_pair_deltas_and_refresh(directed, r, active_days=active_days)
                write_products(local_rows, r)
                if os.getenv("SIMULATE_CRASH_AFTER_COOC") == "1":
                    logger.warning("SIMULATE_CRASH_AFTER_COOC triggered at batch=%s", batch_id)
                    os._exit(1)
                update_realtime(local_rows, r)

                trend_started = time.time()
                t_agg: dict[tuple[int, int, int], float] = defaultdict(float)
                for row in local_rows:
                    w = event_weight(row.event_type)
                    if w <= 0 or row.category_id is None:
                        continue
                    t_ep = int(row.epoch)
                    first_end = (t_ep // slide_s + 1) * slide_s
                    for w_end in range(first_end, first_end + window_s, slide_s):
                        t_agg[(w_end, int(row.category_id), int(row.product_id))] += w
                if t_agg:
                    trend_items = [
                        SimpleNamespace(window_end=e, category_id=c, product_id=p, score=s)
                        for (e, c, p), s in t_agg.items()
                    ]
                    trend_rows = write_window_increments(trend_items, r)
                    touched_windows = {e for e, _, _ in t_agg}
                    end = current_window_end(max(touched_windows), window_s, slide_s)
                    published = publish(end, (), r, touched_windows=touched_windows)
                    evict_expired_windows(r, keep_from_end=end - watermark_s)
                trend_ms = int((time.time() - trend_started) * 1000)

            elif rows:
                # Distributed 3-phase Spark DAG for large bursts / backfill (> small_batch_rows).
                # Phase 1 (by user_id): persist once so Phase 3 reuses the same shuffle layout.
                by_user = (
                    df.repartition(cfg.shuffle_partitions, "user_id")
                    .sortWithinPartitions("user_id", "epoch")
                    .persist()
                )
                deltas_rdd = by_user.rdd.mapPartitions(_phase1_user_partition).persist()

                # Phase 2A: aggregate item counts across all partitions and apply once so
                # every denominator cnt(j) is 100% consistent before refreshing sim:cooc.
                cnt_rows = (
                    deltas_rdd
                    .filter(lambda x: x[0] == "cnt")
                    .map(lambda x: ((x[1], x[2]), x[3]))
                    .reduceByKey(add)
                    .collect()
                )
                if cnt_rows:
                    apply_count_deltas(dict(cnt_rows), r)

                current_day = day_bucket_of(max_epoch)
                evict_old_buckets(r, current_day=current_day)
                active_days = active_day_buckets(r, current_day=current_day)

                # Phase 2B (by product_id): aggregate pair deltas and refresh each sim:cooc:{pid}
                # EXACTLY ONCE across the entire micro-batch (zero race / write amplification).
                (
                    deltas_rdd
                    .filter(lambda x: x[0] == "pair")
                    .flatMap(lambda x: [((x[2], x[1], x[3]), x[4]), ((x[3], x[1], x[2]), x[4])])
                    .reduceByKey(add)
                    .map(lambda kv: (kv[0][0], (kv[0][0], kv[0][1], kv[0][2], kv[1])))
                    .partitionBy(cfg.shuffle_partitions)
                    .values()
                    .foreachPartition(_make_phase2_product_writer(active_days))
                )

                # Product metadata: write latest-epoch attributes once per product_id.
                (
                    df.groupBy("product_id")
                    .agg(
                        F.max_by(
                            F.struct("category_id", "category_code", "brand", "price", "epoch"),
                            F.col("epoch"),
                        ).alias("m")
                    )
                    .foreachPartition(_write_products_partition)
                )

                # Test-only fault injection hook for real-process crash/recovery testing.
                if os.getenv("SIMULATE_CRASH_AFTER_COOC") == "1":
                    logger.warning("SIMULATE_CRASH_AFTER_COOC triggered at batch=%s", batch_id)
                    os._exit(1)

                # Phase 3 (by user_id, after stage barrier): rec:rt sees 100% fresh sim:cooc.
                by_user.foreachPartition(_phase3_realtime_partition)

                # Trending: single-pass aggregation + write + event-time eviction.
                trend_started = time.time()
                trends = (
                    with_weight(df)
                    .where((F.col("weight") > 0) & F.col("category_id").isNotNull())
                    .groupBy(F.window("event_ts", cfg.trend_window, cfg.trend_slide),
                             "category_id", "product_id")
                    .agg(F.sum("weight").alias("score"))
                    .select(F.unix_timestamp(F.col("window.end")).alias("window_end"),
                            "category_id", "product_id", "score")
                )
                part_results = trends.rdd.mapPartitions(_write_trend_partition).collect()
                trend_rows = sum(c for c, _ in part_results)
                touched_windows: set[int] = set()
                for _, ws in part_results:
                    touched_windows.update(ws)
                if trend_rows and touched_windows:
                    end = current_window_end(max(touched_windows), window_s, slide_s)
                    published = publish(end, (), r, touched_windows=touched_windows)
                    evict_expired_windows(r, keep_from_end=end - watermark_s)
                trend_ms = int((time.time() - trend_started) * 1000)

            ms = int((time.time() - started) * 1000)
            # All rows in this micro-batch are visible after the sink writes.
            # The oldest 5% of Kafka timestamps gives a batch-level p95 latency.
            kafka_p95_ms = max(0, int((time.time() - kafka_p05) * 1000)) if kafka_p05 else None
            pipe = r.pipeline(transaction=True)
            pipe.hset(META_STREAM, mapping={
                "events_query_id": state["query_id"],
                "events_batch_id": batch_id,
                "events_batch_rows": rows,
                "events_batch_ms": ms,
                "events_processed_at": _now(),
                "events_recovery_blocked": "0",
                "trending_batch_id": batch_id,
                "trending_updated_rows": trend_rows,
                "trending_batch_ms": trend_ms,
                "trending_processed_at": _now(),
                **({"events_max_event_time": max_time} if max_time else {}),
                **({"events_kafka_to_redis_p95_ms": kafka_p95_ms} if kafka_p95_ms is not None else {}),
                **({"trending_window_end": datetime.fromtimestamp(published, timezone.utc)
                    .strftime("%Y-%m-%dT%H:%M:%SZ")} if published else {}),
            })
            pipe.hincrby(META_STREAM, "events_total_rows", rows)
            pipe.set(batch_rows_key(query_id, batch_id), rows, ex=86400)
            pipe.set(last_batch_key(query_id), batch_id)
            pipe.delete(active_batch_key(query_id))
            pipe.execute()
            logger.info("events batch=%s rows=%s max_event_time=%s %sms", batch_id, rows, max_time, ms)
        finally:
            if deltas_rdd is not None:
                deltas_rdd.unpersist()
            if by_user is not None:
                by_user.unpersist()
            df.unpersist()

    return process


# ---- Wiring ----------------------------------------------------------------

def build_queries(spark: SparkSession, cfg: Config):
    parsed = parse_events(read_source(spark, cfg))
    base = valid_events(parsed).observe("valid_events", F.count(F.lit(1)).alias("rows"))

    def start(df: DataFrame, name: str, writer):
        w = (df.writeStream.queryName(name).outputMode("append").foreachBatch(writer)
               .option("checkpointLocation", cfg.checkpoint_for(name)))
        w = w.trigger(availableNow=True) if cfg.available_now else w.trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        return w.start()

    events = with_watermark_and_dedup(base, cfg.watermark)

    return [start(events, "events", make_events_writer(cfg))]


def main() -> None:
    cfg = Config()
    spark = build_spark(cfg)
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    from streaming.monitoring.progress import ProgressListener
    spark.streams.addListener(ProgressListener(get_redis()))
    logger.info("speed layer starting: %s", {f.name: getattr(cfg, f.name) for f in fields(cfg)})
    queries = build_queries(spark, cfg)
    if cfg.available_now:
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
