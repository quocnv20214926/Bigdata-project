"""Atomic Redis commit markers for the non-idempotent events query.

The marker is deliberately conservative (fail-stop):
  - Together with spark.task.maxFailures=1 and spark.speculation=false, a task
    or process crash mid-batch leaves rt:meta:active_batch:{query_id} in place.
  - On restart, begin_events_batch atomically detects the active marker, flags
    events_recovery_blocked=1 in rt:meta:stream for Prometheus alerting, and
    stops instead of silently double-counting partial non-idempotent writes.
  - An operator clears Pair 2 keys with streaming.reset_speed, resets the Spark
    checkpoint, and replays retained Kafka events cleanly.
"""

from __future__ import annotations

import time

import redis

META_STREAM = "rt:meta:stream"


def last_batch_key(query_id: str) -> str:
    return f"rt:meta:last_batch:{query_id}"


def active_batch_key(query_id: str) -> str:
    return f"rt:meta:active_batch:{query_id}"


def batch_rows_key(query_id: str, batch_id: int) -> str:
    return f"rt:meta:batch_rows:{query_id}:{batch_id}"


def begin_events_batch(r, query_id: str, batch_id: int) -> bool:
    """Atomically guard micro-batch entry using Redis WATCH/MULTI.

    Returns:
      False  if batch_id was already committed (safe skip on checkpoint replay).
      True   after atomically marking active_batch_key for this batch_id.
    Raises:
      RuntimeError if a previous batch left an active marker (partial write).
    """
    lkey = last_batch_key(query_id)
    akey = active_batch_key(query_id)
    while True:
        pipe = r.pipeline(transaction=True)
        try:
            pipe.watch(lkey, akey)
            completed = pipe.get(lkey)
            if completed is not None and int(completed) >= batch_id:
                pipe.unwatch()
                return False
            active = pipe.get(akey)
            if active is not None:
                pipe.unwatch()
                r.hset(META_STREAM, mapping={
                    "events_recovery_blocked": "1",
                    "events_blocked_batch": str(active),
                })
                raise RuntimeError(
                    f"events batch {active} may be partially written; stop and rebuild "
                    "the speed layer from a clean checkpoint before replaying"
                )
            pipe.multi()
            pipe.set(akey, f"{batch_id}:{int(time.time())}")
            pipe.hset(META_STREAM, "events_recovery_blocked", "0")
            pipe.execute()
            return True
        except redis.WatchError:
            continue
        finally:
            pipe.reset()
