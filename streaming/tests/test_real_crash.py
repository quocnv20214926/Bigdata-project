"""Real-process crash and recovery test for the speed layer (file source -> Redis).

Spawns actual Python/Spark subprocesses running streaming.main:
  1. First run sets SIMULATE_CRASH_AFTER_COOC=1 -> process dies abruptly (os._exit(1))
     after Phase 2 has written partial co-occurrence counts, leaving active_batch set.
  2. Second run restarts on the SAME checkpoint without resetting -> fail-stop guard
     blocks execution, sets events_recovery_blocked=1, and does NOT double-count.
  3. Operator runs streaming.reset_speed --execute --confirm REBUILD_SPEED_ONLY,
     removes checkpoint, and replays -> batch_layer key (rec:batch) stays intact and
     speed-layer counts match a clean run 100%.

Requires pyspark + Java 17 and either TEST_REDIS_PORT or redis-server on PATH.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
EXTERNAL_REDIS = bool(os.getenv("TEST_REDIS_PORT"))
if not EXTERNAL_REDIS and not shutil.which("redis-server"):
    pytest.skip("redis-server not installed (or set TEST_REDIS_PORT)", allow_module_level=True)

import redis  # noqa: E402

from common import redis_keys as rk  # noqa: E402
from streaming.sinks import cooc  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _ev(t: str, etype: str, pid: int, uid: int, session: str) -> str:
    return json.dumps({
        "event_time": t, "event_type": etype, "product_id": pid, "category_id": 10,
        "category_code": "electronics.smartphone", "brand": "apple", "price": 500.0,
        "user_id": uid, "user_session": session,
    })


def test_real_spark_process_crash_and_clean_rebuild(tmp_path):
    port = int(os.getenv("TEST_REDIS_PORT") or _free_port())
    proc = None
    if not EXTERNAL_REDIS:
        proc = subprocess.Popen(
            ["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
            stdout=subprocess.DEVNULL,
        )
    r = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    try:
        for _ in range(50):
            try:
                r.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.1)
        r.flushdb()
        # Seed a Pair 1 batch key to verify reset_speed never touches it.
        r.zadd(rk.rec_batch(999), {"42": 0.95})

        inp = tmp_path / "in"
        ckpt = tmp_path / "ckpt"
        inp.mkdir()
        (inp / "part-0.json").write_text("\n".join([
            _ev("2019-10-01T10:00:00Z", "view", 100, 1, "s1"),
            _ev("2019-10-01T10:01:00Z", "view", 101, 1, "s1"),
            _ev("2019-10-01T10:02:00Z", "view", 100, 2, "s2"),
            _ev("2019-10-01T10:03:00Z", "cart", 101, 2, "s2"),
        ]) + "\n")

        base_env = {
            **os.environ,
            "PYTHONPATH": os.pathsep.join(filter(None, [str(ROOT), os.environ.get("PYTHONPATH")])),
            "PYSPARK_PYTHON": sys.executable,
            "PYSPARK_DRIVER_PYTHON": sys.executable,
            "STREAM_SOURCE": "file",
            "INPUT_DIR": str(inp),
            "CHECKPOINT_LOCATION": str(ckpt),
            "AVAILABLE_NOW": "1",
            "SHUFFLE_PARTITIONS": "2",
            "REDIS_HOST": "127.0.0.1",
            "REDIS_PORT": str(port),
            "SPARK_LOG_LEVEL": "ERROR",
        }

        # 1. Crash abruptly mid-batch (after Phase 2 wrote cooc, before commit).
        crash_run = subprocess.run(
            [sys.executable, "-m", "streaming.main"],
            env={**base_env, "SIMULATE_CRASH_AFTER_COOC": "1"},
            capture_output=True, text=True, timeout=180,
        )
        assert crash_run.returncode != 0
        assert r.hget(cooc.pair_key(100, "20191001"), "101") == "2"

        # 2. Restart on same checkpoint -> fail-stop blocks replay, zero double-count.
        blocked_run = subprocess.run(
            [sys.executable, "-m", "streaming.main"],
            env={**base_env, "SIMULATE_CRASH_AFTER_COOC": "0"},
            capture_output=True, text=True, timeout=180,
        )
        assert blocked_run.returncode != 0
        assert "partially written" in (blocked_run.stderr + blocked_run.stdout)
        assert r.hget("rt:meta:stream", "events_recovery_blocked") == "1"
        assert r.hget(cooc.pair_key(100, "20191001"), "101") == "2"  # NOT 4!

        # 3. Operator rebuild: reset_speed + clean checkpoint + replay.
        reset_run = subprocess.run(
            [sys.executable, "-m", "streaming.reset_speed", "--execute", "--confirm", "REBUILD_SPEED_ONLY"],
            env=base_env, capture_output=True, text=True, timeout=30,
        )
        assert reset_run.returncode == 0
        assert r.zscore(rk.rec_batch(999), "42") == 0.95  # Batch layer preserved!
        shutil.rmtree(ckpt)

        clean_run = subprocess.run(
            [sys.executable, "-m", "streaming.main"],
            env={**base_env, "SIMULATE_CRASH_AFTER_COOC": "0"},
            capture_output=True, text=True, timeout=180,
        )
        assert clean_run.returncode == 0, clean_run.stderr
        assert r.hget("rt:meta:stream", "events_recovery_blocked") == "0"
        assert int(r.hget("rt:meta:stream", "events_total_rows")) == 4
        assert r.hget(cooc.pair_key(100, "20191001"), "101") == "2"
        assert r.zscore(rk.rec_rt(1), "100") is not None
    finally:
        if proc is not None:
            proc.terminate()
            proc.wait(timeout=10)
