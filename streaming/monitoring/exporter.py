"""Prometheus exporter of the speed layer (week 7, hardened observability).

Spark stores Kafka offsets in its checkpoint and records per-batch progress and
per-partition committed offsets in Redis (rt:meta:stream, rt:meta:kafka_offsets).
This exporter publishes:

  Counters (Prometheus CounterMetricFamily):
    stream_events_total                     events applied after dedup
    stream_input_events_total               Kafka/file input rows
    stream_filtered_events_total            input rows not applied to sinks
    stream_invalid_events_total             invalid JSON or event fields
    stream_duplicate_events_total           valid duplicates removed
    stream_late_events_total                rows dropped by watermark

  Gauges (Prometheus GaugeMetricFamily):
    stream_recovery_blocked                 1 if fail-stop active_batch guard blocked restart, else 0
    stream_kafka_to_redis_p95_seconds       batch-level p95 from Kafka timestamp to Redis commit
    stream_batch_id{query}, stream_batch_rows{query},
    stream_batch_duration_seconds{query}, stream_last_batch_timestamp_seconds{query}
    stream_event_time_seconds, stream_trending_window_end_seconds
    kafka_topic_end_offset{topic,partition} high watermark of each Kafka partition
    stream_kafka_committed_offset{topic,partition} Spark committed endOffset per partition
    stream_kafka_consumer_lag{topic,partition} exact lag = max(0, end_offset - committed_offset)
    redis_used_memory_bytes, redis_keys, redis_connected_clients, redis_ops_per_second
    redis_keys_by_prefix{prefix}            throttled SCAN in background thread

Run: python -m streaming.monitoring.exporter   (port EXPORTER_PORT, default 9108)
"""

from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime

import redis
from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, CounterMetricFamily, GaugeMetricFamily
from prometheus_client.registry import Collector

log = logging.getLogger("exporter")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_EVENTS", "events")
PORT = int(os.getenv("EXPORTER_PORT", "9108"))
KEY_COUNT_SECONDS = int(os.getenv("KEY_COUNT_SECONDS", "120"))
KEY_SCAN_COUNT = int(os.getenv("KEY_SCAN_COUNT", "500"))
KEY_SCAN_SLEEP_SECONDS = float(os.getenv("KEY_SCAN_SLEEP_SECONDS", "0.005"))

STREAM_META = "rt:meta:stream"
META_KAFKA_OFFSETS = "rt:meta:kafka_offsets"
PREFIXES = ["user:recent", "user:bought", "rec:rt", "sim:cooc", "trend:cat", "rt:prod",
            "rec:batch", "sim:item", "pop:cat", "batch:prod"]
QUERIES = ["events", "trending"]


def _iso_epoch(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _num(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def prefix_of(key: str) -> str | None:
    for p in PREFIXES:
        if key.startswith(p + ":"):
            return p
    return None


class KeyCounter(threading.Thread):
    """Counts keys per prefix with throttled SCAN (never KEYS), off the scrape path."""

    def __init__(self, r: redis.Redis, scan_count: int = KEY_SCAN_COUNT,
                 sleep_seconds: float = KEY_SCAN_SLEEP_SECONDS):
        super().__init__(daemon=True)
        self.r = r
        self.scan_count = scan_count
        self.sleep_seconds = sleep_seconds
        self.counts: dict[str, int] = {}

    def count_once(self) -> dict[str, int]:
        counts = {p: 0 for p in PREFIXES}
        cursor = 0
        while True:
            cursor, keys = self.r.scan(cursor=cursor, count=self.scan_count)
            for key in keys:
                p = prefix_of(key)
                if p:
                    counts[p] += 1
            if cursor == 0:
                break
            if self.sleep_seconds > 0:
                time.sleep(self.sleep_seconds)
        return counts

    def run(self) -> None:
        while True:
            try:
                self.counts = self.count_once()
            except redis.RedisError as exc:
                log.warning("key count failed: %s", exc)
            time.sleep(KEY_COUNT_SECONDS)


class PipelineCollector(Collector):
    def __init__(self, r: redis.Redis, consumer=None, key_counter: KeyCounter | None = None):
        self.r = r
        self.consumer = consumer
        self.key_counter = key_counter

    # -- Kafka ------------------------------------------------------------------
    def kafka_offsets(self) -> dict[int, int]:
        if self.consumer is None:
            return {}
        from confluent_kafka import TopicPartition
        meta = self.consumer.list_topics(TOPIC, timeout=2)
        topic = meta.topics.get(TOPIC)
        if topic is None or topic.error is not None:
            return {}
        out = {}
        for pid in topic.partitions:
            _, high = self.consumer.get_watermark_offsets(TopicPartition(TOPIC, pid), timeout=2, cached=False)
            out[pid] = high
        return out

    # -- collect ------------------------------------------------------------------
    def collect(self):
        up = GaugeMetricFamily("stream_exporter_redis_up", "1 if Redis answered the last scrape")
        try:
            meta = self.r.hgetall(STREAM_META)
            dbsize = self.r.dbsize()
            committed_raw = self.r.hgetall(META_KAFKA_OFFSETS)
            up.add_metric([], 1)
        except redis.RedisError:
            up.add_metric([], 0)
            yield up
            return
        yield up
        try:
            info = self.r.info()
        except redis.RedisError:            # INFO can be disabled (rename-command): skip those gauges
            info = {}

        # Cumulative totals use CounterMetricFamily (proper Prometheus counter semantics).
        for field, metric, doc in (
            ("events_total_rows", "stream_events", "Events processed by the events query (after dedup)"),
            ("events_input_total_rows", "stream_input_events", "Kafka/file input rows"),
            ("events_filtered_total_rows", "stream_filtered_events", "Input rows not applied to sinks"),
            ("events_invalid_total_rows", "stream_invalid_events", "Invalid JSON or event fields"),
            ("events_duplicate_total_rows", "stream_duplicate_events", "Valid duplicate rows removed"),
            ("events_late_total_rows", "stream_late_events", "Rows dropped by the watermark"),
        ):
            counter = CounterMetricFamily(metric, doc)
            counter.add_metric([], _num(meta.get(field)) or 0)
            yield counter

        # Fail-stop recovery status (1 = blocked waiting for operator rebuild).
        blocked_val = 1.0 if str(meta.get("events_recovery_blocked", "0")) == "1" else 0.0
        blocked = GaugeMetricFamily(
            "stream_recovery_blocked",
            "1 if the streaming query stopped due to a partially written batch marker",
        )
        blocked.add_metric([], blocked_val)
        yield blocked

        latency = _num(meta.get("events_kafka_to_redis_p95_ms"))
        if latency is not None:
            gauge = GaugeMetricFamily("stream_kafka_to_redis_p95_seconds",
                                      "Batch p95 from Kafka timestamp until Redis sink completion")
            gauge.add_metric([], latency / 1000)
            yield gauge

        gauges = {
            "batch_id": GaugeMetricFamily("stream_batch_id", "Last micro-batch id", labels=["query"]),
            "rows": GaugeMetricFamily("stream_batch_rows", "Rows in the last micro-batch", labels=["query"]),
            "ms": GaugeMetricFamily("stream_batch_duration_seconds", "Duration of the last micro-batch",
                                    labels=["query"]),
            "at": GaugeMetricFamily("stream_last_batch_timestamp_seconds",
                                    "Wall-clock time of the last micro-batch", labels=["query"]),
        }
        for q in QUERIES:
            rows_field = "events_batch_rows" if q == "events" else "trending_updated_rows"
            values = {
                "batch_id": _num(meta.get(f"{q}_batch_id")),
                "rows": _num(meta.get(rows_field)),
                "ms": (_num(meta.get(f"{q}_batch_ms")) or 0) / 1000 if meta.get(f"{q}_batch_ms") else None,
                "at": _iso_epoch(meta.get(f"{q}_processed_at")),
            }
            for name, v in values.items():
                if v is not None:
                    gauges[name].add_metric([q], v)
        yield from gauges.values()

        clock = _iso_epoch(meta.get("events_max_event_time"))
        if clock is not None:
            g = GaugeMetricFamily("stream_event_time_seconds", "Newest event time processed (stream clock)")
            g.add_metric([], clock)
            yield g
        window = _iso_epoch(meta.get("trending_window_end"))
        if window is not None:
            g = GaugeMetricFamily("stream_trending_window_end_seconds", "End of the last published trending window")
            g.add_metric([], window)
            yield g

        committed = {int(p): int(v) for p, v in committed_raw.items() if str(p).isdigit()}
        if committed:
            cg = GaugeMetricFamily("stream_kafka_committed_offset",
                                   "Latest Kafka offset committed by Spark Structured Streaming",
                                   labels=["topic", "partition"])
            for pid, off in sorted(committed.items()):
                cg.add_metric([TOPIC, str(pid)], off)
            yield cg

        try:
            offsets = self.kafka_offsets()
        except Exception as exc:                                # Kafka down: keep the Redis metrics
            log.warning("kafka offsets failed: %s", exc)
            offsets = {}
        if offsets:
            end_g = GaugeMetricFamily("kafka_topic_end_offset", "Messages written to the partition",
                                      labels=["topic", "partition"])
            lag_g = GaugeMetricFamily("stream_kafka_consumer_lag",
                                      "Exact unread messages per partition (end_offset - committed_offset)",
                                      labels=["topic", "partition"])
            for pid, high in sorted(offsets.items()):
                end_g.add_metric([TOPIC, str(pid)], high)
                lag = max(0, high - committed.get(pid, 0))
                lag_g.add_metric([TOPIC, str(pid)], lag)
            yield end_g
            yield lag_g

        for name, field, doc in [
            ("redis_used_memory_bytes", "used_memory", "Redis memory in use"),
            ("redis_connected_clients", "connected_clients", "Redis client connections"),
            ("redis_ops_per_second", "instantaneous_ops_per_sec", "Redis commands per second"),
        ]:
            if field not in info:
                continue
            g = GaugeMetricFamily(name, doc)
            g.add_metric([], _num(info.get(field)) or 0)
            yield g
        g = GaugeMetricFamily("redis_keys", "Keys in the Redis database")
        g.add_metric([], dbsize)
        yield g

        if self.key_counter is not None and self.key_counter.counts:
            g = GaugeMetricFamily("redis_keys_by_prefix", "Keys per prefix (throttled background SCAN)",
                                  labels=["prefix"])
            for p, n in self.key_counter.counts.items():
                g.add_metric([p], n)
            yield g


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                    socket_connect_timeout=2, socket_timeout=5)
    consumer = None
    try:
        from confluent_kafka import Consumer
        consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "pair2-exporter",
                             "enable.auto.commit": False})
    except Exception as exc:
        log.warning("no Kafka client, offsets not exported: %s", exc)
    counter = None
    if KEY_COUNT_SECONDS > 0:
        counter = KeyCounter(r)
        counter.start()
    REGISTRY.register(PipelineCollector(r, consumer, counter))
    start_http_server(PORT)
    log.info("exporter on :%d (redis %s:%d, kafka %s, topic %s)", PORT, REDIS_HOST, REDIS_PORT,
             KAFKA_BOOTSTRAP, TOPIC)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
