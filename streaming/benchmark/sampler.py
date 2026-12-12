"""Sample the speed layer during a replay, for the scale test (A1).

Every --interval seconds it records one row:

  wall time, events processed (rt:meta:stream), last micro-batch (id, rows, duration,
  Kafka-to-Redis p95), stream clock, Kafka end offsets and the offsets Spark has
  processed (rt:meta:kafka_offsets) -> consumer lag, Redis memory and key count,
  keys evicted by maxmemory (volatile-lru), and every --prefix-every samples the
  number of keys per prefix (SCAN).

It stops when the stream has been idle (no new events processed) for --idle seconds
and the lag is 0, or after --max-seconds. Kafka is optional (--source file runs).

    python -m streaming.benchmark.sampler --out docs/scale/run1.csv
    python -m streaming.benchmark.report docs/scale/run1.csv --label "50k offsets, 6 partitions"
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import time
from datetime import datetime, timezone

import redis

log = logging.getLogger("sampler")

META = "rt:meta:stream"
OFFSETS = "rt:meta:kafka_offsets"
PREFIXES = ("user:recent", "user:bought", "rec:rt", "sim:cooc", "rt:cooc:pair", "rt:cooc:cnt",
            "rt:sess", "rt:prod", "trend:cat", "rt:trend")
FIELDS = ["t", "elapsed_s", "events_total", "batch_id", "batch_rows", "batch_ms", "kafka_to_redis_p95_ms",
          "stream_clock", "kafka_end", "kafka_processed", "lag", "redis_used_bytes", "redis_keys", "redis_evicted_keys",
          "recovery_blocked"] + [f"keys_{p.replace(':', '_')}" for p in PREFIXES]


def iso_epoch(value):
    if not value:
        return ""
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())


class KafkaEnds:
    """Sum of the end offsets of the topic (None when Kafka is not reachable)."""

    def __init__(self, bootstrap: str, topic: str):
        self.topic = topic
        try:
            from confluent_kafka import Consumer
            self.consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "scale-sampler",
                                      "enable.auto.commit": False})
        except Exception as exc:  # no client or no broker: file-source runs
            log.warning("no Kafka offsets: %s", exc)
            self.consumer = None

    def total(self):
        if self.consumer is None:
            return None
        from confluent_kafka import TopicPartition
        try:
            meta = self.consumer.list_topics(self.topic, timeout=3)
            parts = meta.topics[self.topic].partitions
            return sum(self.consumer.get_watermark_offsets(TopicPartition(self.topic, p), timeout=3,
                                                           cached=False)[1] for p in parts)
        except Exception as exc:
            log.warning("kafka offsets failed: %s", exc)
            return None


def count_prefixes(r: redis.Redis) -> dict[str, int]:
    counts = dict.fromkeys(PREFIXES, 0)
    for key in r.scan_iter(count=2000):
        for p in PREFIXES:
            if key.startswith(p + ":"):
                counts[p] += 1
                break
    return counts


def sample_loop(r: redis.Redis, kafka: KafkaEnds | None, out: str, interval: float, idle: float,
                max_seconds: float, prefix_every: int) -> int:
    started = time.time()
    last_total, last_change = None, time.time()
    prefixes: dict[str, int] = {}
    n = 0
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        while True:
            meta = r.hgetall(META)
            processed = r.hgetall(OFFSETS)
            info = {**r.info("memory"), **r.info("stats")}
            end = kafka.total() if kafka else None
            done = sum(int(v) for v in processed.values()) if processed else None
            if n % prefix_every == 0:
                prefixes = count_prefixes(r)
            total = int(meta.get("events_total_rows", 0))
            row = {
                "t": int(time.time()), "elapsed_s": round(time.time() - started, 1), "events_total": total,
                "batch_id": meta.get("events_batch_id", ""), "batch_rows": meta.get("events_batch_rows", ""),
                "batch_ms": meta.get("events_batch_ms", ""),
                "kafka_to_redis_p95_ms": meta.get("events_kafka_to_redis_p95_ms", ""),
                "stream_clock": iso_epoch(meta.get("events_max_event_time")),
                "kafka_end": "" if end is None else end, "kafka_processed": "" if done is None else done,
                "lag": "" if end is None or done is None else max(0, end - done),
                "redis_used_bytes": info.get("used_memory", ""), "redis_keys": r.dbsize(),
                "redis_evicted_keys": info.get("evicted_keys", ""),
                "recovery_blocked": meta.get("events_recovery_blocked", "0"),
                **{f"keys_{p.replace(':', '_')}": prefixes.get(p, "") for p in PREFIXES},
            }
            w.writerow(row)
            f.flush()
            n += 1
            if total != last_total:
                last_total, last_change = total, time.time()
            lag_zero = row["lag"] in ("", 0)
            if total and lag_zero and time.time() - last_change > idle:
                log.info("idle for %.0f s with no lag: done (%s samples)", idle, n)
                break
            if time.time() - started > max_seconds:
                log.info("max duration reached (%s samples)", n)
                break
            if n % 12 == 0:
                log.info("events=%s lag=%s batch=%s rows/%s ms redis=%.0f MB", f"{total:,}", row["lag"],
                         row["batch_rows"], row["batch_ms"], (info.get("used_memory") or 0) / 2**20)
            time.sleep(interval)
    return n


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", required=True, help="CSV file to write")
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--idle", type=float, default=60.0, help="stop after this long with no progress and no lag")
    p.add_argument("--max-seconds", type=float, default=6 * 3600)
    p.add_argument("--prefix-every", type=int, default=12, help="count keys per prefix every N samples")
    p.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "localhost"))
    p.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    p.add_argument("--kafka", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
                   help="bootstrap servers; 'none' for file-source runs")
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_EVENTS", "events"))
    a = p.parse_args()
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(message)s")
    r = redis.Redis(host=a.redis_host, port=a.redis_port, decode_responses=True)
    kafka = None if a.kafka == "none" else KafkaEnds(a.kafka, a.topic)
    n = sample_loop(r, kafka, a.out, a.interval, a.idle, a.max_seconds, a.prefix_every)
    print(f"{n} samples -> {a.out}")


if __name__ == "__main__":
    main()
