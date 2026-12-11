"""Measure the bounded daily-bucketed co-occurrence state on a fresh, temporary Redis server.

Example:
  python -m streaming.measure_cooc_memory --file data/sample/oct_sample.csv \
      --redis-server redis-server --limit 20000 --step 5000
  # Or point to an already-running Redis (e.g. Docker container on port 6390):
  python -m streaming.measure_cooc_memory --file data/sample/oct_sample.csv \
      --redis-port 6390 --flush --limit 20000 --step 5000
"""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import time
from types import SimpleNamespace

import redis

from ingestion.replayer import read_events
from streaming.sinks.cooc import COOC_HORIZON_DAYS, COOC_MAX_RAW_PAIRS, write_partition_cooc


def _to_row(ev) -> SimpleNamespace:
    return SimpleNamespace(
        user_id=ev.user_id,
        product_id=ev.product_id,
        event_type=ev.event_type,
        epoch=int(ev.event_time.timestamp()),
        user_session=ev.user_session,
    )


def _pipelined_sum(r, keys: list[str], cmd: str) -> int:
    if not keys:
        return 0
    total = 0
    for start in range(0, len(keys), 2000):
        pipe = r.pipeline(transaction=False)
        for k in keys[start:start + 2000]:
            getattr(pipe, cmd)(k)
        total += sum(v or 0 for v in pipe.execute())
    return total


def memory_snapshot(r, processed: int) -> dict:
    pair_keys = list(r.scan_iter(match="rt:cooc:pair:*", count=2000)) + [
        k for k in r.scan_iter(match="rt:cooc:*", count=2000)
        if not k.startswith(("rt:cooc:cnt", "rt:cooc:pair:", "rt:cooc:day_prods:", "rt:cooc:active_days"))
    ]
    count_keys = list(r.scan_iter(match="rt:cooc:cnt*", count=2000))
    sim_keys = list(r.scan_iter(match="sim:cooc:*", count=2000))

    no_ttl = 0
    for start in range(0, len(pair_keys) + len(count_keys), 2000):
        batch = (pair_keys + count_keys)[start:start + 2000]
        pipe = r.pipeline(transaction=False)
        for k in batch:
            pipe.ttl(k)
        no_ttl += sum(1 for v in pipe.execute() if v == -1)

    max_pairs = 0
    for start in range(0, len(pair_keys), 2000):
        batch = pair_keys[start:start + 2000]
        pipe = r.pipeline(transaction=False)
        for k in batch:
            pipe.hlen(k)
        max_pairs = max(max_pairs, max(pipe.execute(), default=0))

    return {
        "events": processed,
        "redis_used_bytes": int(r.info("memory")["used_memory"]),
        "pair_keys": len(pair_keys),
        "pair_bytes": _pipelined_sum(r, pair_keys, "memory_usage"),
        "count_keys": len(count_keys),
        "count_bytes": _pipelined_sum(r, count_keys, "memory_usage"),
        "similarity_keys": len(sim_keys),
        "similarity_bytes": _pipelined_sum(r, sim_keys, "memory_usage"),
        "max_raw_pairs_in_hash": max_pairs,
        "keys_without_ttl": no_ttl,
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", required=True)
    p.add_argument("--redis-server", default=None, help="spawn a temporary redis-server binary")
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=None, help="connect to an existing Redis port")
    p.add_argument("--flush", action="store_true", help="FLUSHDB before measuring on an existing Redis")
    p.add_argument("--limit", type=int, default=20000)
    p.add_argument("--step", type=int, default=5000)
    p.add_argument("--horizon-days", type=int, default=COOC_HORIZON_DAYS)
    p.add_argument("--max-raw-pairs", type=int, default=COOC_MAX_RAW_PAIRS)
    p.add_argument("--output")
    args = p.parse_args()
    if args.limit <= 0 or args.step <= 0:
        p.error("limit and step must be positive")
    if not args.redis_server and args.redis_port is None:
        p.error("provide either --redis-server or --redis-port")

    proc = None
    if args.redis_server:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        proc = subprocess.Popen(
            [args.redis_server, "--bind", "127.0.0.1", "--port", str(port), "--save", "", "--appendonly", "no"],
            stdout=subprocess.DEVNULL,
        )
        host = "127.0.0.1"
    else:
        host, port = args.redis_host, args.redis_port

    r = redis.Redis(host=host, port=port, decode_responses=True)
    try:
        for _ in range(50):
            try:
                r.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.1)
        else:
            raise RuntimeError("Redis did not respond")
        if args.flush:
            r.flushdb()
        snapshots = []
        chunk = []
        processed = 0
        for event in read_events([args.file]):
            chunk.append(_to_row(event))
            if len(chunk) == min(args.step, args.limit - processed):
                write_partition_cooc(
                    chunk, r, max_raw_pairs=args.max_raw_pairs, horizon_days=args.horizon_days,
                )
                processed += len(chunk)
                chunk.clear()
                snapshots.append(memory_snapshot(r, processed))
                print(json.dumps(snapshots[-1]), flush=True)
            if processed >= args.limit:
                break
        if chunk and processed < args.limit:
            write_partition_cooc(
                chunk, r, max_raw_pairs=args.max_raw_pairs, horizon_days=args.horizon_days,
            )
            processed += len(chunk)
            snapshots.append(memory_snapshot(r, processed))
            print(json.dumps(snapshots[-1]), flush=True)
        result = {
            "file": args.file,
            "limit": args.limit,
            "step": args.step,
            "horizon_days": args.horizon_days,
            "max_raw_pairs": args.max_raw_pairs,
            "snapshots": snapshots,
        }
        if args.output:
            with open(args.output, "w", encoding="utf-8") as f:
                json.dump(result, f, indent=2)
                f.write("\n")
    finally:
        if proc is not None:
            proc.terminate()
            proc.wait(timeout=10)


if __name__ == "__main__":
    main()
