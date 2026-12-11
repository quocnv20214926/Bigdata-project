"""Opt-in Kafka -> Spark -> Redis test on a real local broker and Redis server.

Set KAFKA_TEST_BOOTSTRAP, REDIS_SERVER_BIN and SPARK_KAFKA_IVY before running.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import uuid

import pytest

pyspark = pytest.importorskip("pyspark")
if not all(os.getenv(x) for x in ("KAFKA_TEST_BOOTSTRAP", "REDIS_SERVER_BIN", "SPARK_KAFKA_IVY")):
    pytest.skip("real Kafka integration environment not configured", allow_module_level=True)

import redis
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession

from common import redis_keys as rk
from streaming.main import Config, META_STREAM, build_queries
from streaming.monitoring.progress import ProgressListener


def event(t, typ, pid, uid, session):
    return json.dumps({"event_time": t, "event_type": typ, "product_id": pid,
                       "category_id": 10, "category_code": None, "brand": None,
                       "price": 1.0, "user_id": uid, "user_session": session})


def test_kafka_to_redis_dedup_and_latency(tmp_path):
    bootstrap = os.environ["KAFKA_TEST_BOOTSTRAP"]
    topic = f"events-test-{uuid.uuid4().hex[:10]}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(30)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen([os.environ["REDIS_SERVER_BIN"], "--bind", "127.0.0.1",
                             "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL)
    r = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    spark = None
    try:
        for _ in range(50):
            try:
                r.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.1)
        else:
            raise RuntimeError("test Redis did not start")
        # Spark workers inherit the driver environment at SparkSession start.
        os.environ["REDIS_HOST"] = "127.0.0.1"
        os.environ["REDIS_PORT"] = str(port)

        messages = [event("2019-10-01T10:00:00Z", "view", 100, 1, "s1"),
                    event("2019-10-01T10:01:00Z", "view", 101, 1, "s1"),
                    event("2019-10-01T10:01:00Z", "view", 101, 1, "s1"),
                    event("2019-10-01T10:02:00Z", "view", 100, 2, "s2"),
                    event("2019-10-01T10:03:00Z", "cart", 101, 2, "s2")]
        producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
        for msg in messages:
            producer.produce(topic, key=str(json.loads(msg)["user_id"]), value=msg)
        assert producer.flush(30) == 0

        spark = (SparkSession.builder.master("local[2]").appName("kafka-speed-test")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
                 .config("spark.jars.ivy", os.environ["SPARK_KAFKA_IVY"])
                 .config("spark.jars.repositories", "https://repo.huaweicloud.com/repository/maven")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        spark.streams.addListener(ProgressListener(r))
        cfg = Config(source="kafka", kafka_bootstrap=bootstrap, topic=topic,
                     checkpoint=str(tmp_path / "checkpoint"), available_now=True,
                     shuffle_partitions=2)
        for q in build_queries(spark, cfg):
            q.awaitTermination(180)
            assert q.exception() is None, q.exception()
        for _ in range(50):
            if r.hget(META_STREAM, "events_input_total_rows"):
                break
            time.sleep(0.1)
        assert int(r.hget(META_STREAM, "events_total_rows")) == 4
        assert int(r.hget(META_STREAM, "events_input_total_rows")) == 5
        assert int(r.hget(META_STREAM, "events_duplicate_total_rows")) == 1
        assert r.zscore(rk.trend_cat(10), "101") == 4.0
        assert r.zscore(rk.rec_rt(1), "100") is not None
        assert int(r.hget(META_STREAM, "events_kafka_to_redis_p95_ms")) >= 0
    finally:
        if spark is not None:
            spark.stop()
        proc.terminate()
        proc.wait(timeout=10)
        try:
            admin.delete_topics([topic])[topic].result(30)
        except Exception:
            # Broker shutdown must not hide the assertion that failed above.
            pass
