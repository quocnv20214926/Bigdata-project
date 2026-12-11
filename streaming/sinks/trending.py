"""Sink: trending products in the last hour (week 4, hardened with event-time eviction).

The events query in main.py aggregates each deduplicated micro-batch in event time:

    groupBy(window(event_ts, "1 hour", "5 minutes"), category_id, product_id)
        .agg(sum(weight))                      # view 1, cart 3, purchase 5

Each row is an increment for that window and is added with ZINCRBY.
Internal window keys are managed in EVENT TIME rather than wall-clock TTL alone:
  - rt:trend:active_windows                  ZSET   window_end -> window_end
  - rt:trend:cat:{category_id}:{window_end}  ZSET   per-window totals (safety TTL 24 h)
  - rt:trend:global:{window_end}             ZSET   per-window totals (safety TTL 24 h)
  - rt:trend:cats:{window_end}               SET    categories seen in that window
  - rt:trend:published_end                   STRING window_end currently published
  - rt:trend:published_cats                  SET    categories published in the current window
  - trend:cat:{category_id}, trend:global    ZSET   contract keys: top TREND_TOP_N, TTL 1 h

Key improvements:
  1. Event-time eviction (evict_expired_windows): immediately UNLINKs internal
     windows older than the active watermark horizon, preventing Redis memory
     explosion during fast replays (--speed 60 / --speed 0) while preventing
     premature expiry when a stream pauses.
  2. Late-event republish: when a late batch (within watermark) increments the
     currently published window, publish() republishes that window instead of
     silently skipping it.
  3. Stale category cleanup: when rolling over to a newer window, categories
     that had zero events in the new window are removed from trend:cat:{c} so
     the API falls back cleanly to pop:cat:{c}.
"""

from __future__ import annotations

import re
from typing import Iterable, Optional

from common import redis_keys as rk

TREND_TOP_N = 100        # products kept in trend:cat / trend:global (API k is at most 50)
WINDOW_KEEP = 200        # products kept in each internal per-window key (write_window_totals only)
WINDOW_TTL = 24 * rk.HOUR  # wall-clock safety net; primary cleanup is event-time eviction
PUBLISHED_END = "rt:trend:published_end"
PUBLISHED_CATS = "rt:trend:published_cats"
ACTIVE_WINDOWS = "rt:trend:active_windows"


def window_cat_key(category_id: int, window_end: int) -> str:
    return f"rt:trend:cat:{category_id}:{window_end}"


def window_global_key(window_end: int) -> str:
    return f"rt:trend:global:{window_end}"


def window_categories_key(window_end: int) -> str:
    return f"rt:trend:cats:{window_end}"


_UNITS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}


def duration_seconds(text: str) -> int:
    """'1 hour' -> 3600, '5 minutes' -> 300 (the formats Spark's window() accepts here)."""
    m = re.fullmatch(r"\s*(\d+)\s*(second|minute|hour|day)s?\s*", text.lower())
    if not m:
        raise ValueError(f"unsupported duration: {text!r}")
    return int(m.group(1)) * _UNITS[m.group(2)]


def current_window_end(max_window_end: int, window_seconds: int, slide_seconds: int) -> int:
    """End of the window covering the last hour up to the newest event of the batch."""
    return int(max_window_end) - window_seconds + slide_seconds


def current_window_end_from_epoch(max_event_epoch: int, slide_seconds: int) -> int:
    """First slide boundary strictly after max_event_epoch, matching Spark's window()."""
    return (int(max_event_epoch) // slide_seconds + 1) * slide_seconds


def write_window_totals(rows: Iterable, r, keep: int = WINDOW_KEEP, flush_every: int = 5000) -> int:
    """Store per-window totals (used by offline replay_eval). Rows have window_end, category_id, product_id, score."""
    pipe = r.pipeline(transaction=False)
    touched: set[str] = set()
    windows: set[int] = set()
    n = 0

    def flush() -> None:
        for w in windows:
            pipe.zadd(ACTIVE_WINDOWS, {str(w): w})
        if windows:
            pipe.expire(ACTIVE_WINDOWS, WINDOW_TTL)
        for key in touched:
            if not key.startswith("rt:trend:cats:"):
                pipe.zremrangebyrank(key, 0, -(keep + 1))
            pipe.expire(key, WINDOW_TTL)
        pipe.execute()
        touched.clear()
        windows.clear()

    for row in rows:
        end, pid, score = int(row.window_end), str(row.product_id), float(row.score)
        windows.add(end)
        for key in (window_cat_key(row.category_id, end), window_global_key(end)):
            # GT: a late micro-batch can never lower a total that is already stored.
            pipe.zadd(key, {pid: score}, gt=True)
            touched.add(key)
        cats_key = window_categories_key(end)
        pipe.sadd(cats_key, int(row.category_id))
        touched.add(cats_key)
        n += 1
        if n % flush_every == 0:
            flush()
    if touched or windows:
        flush()
    return n


def write_window_increments(rows: Iterable, r, flush_every: int = 5000) -> int:
    """Accumulate deduplicated micro-batch totals in Redis.

    Internal windows retain all products until event-time eviction so trimming
    cannot drop a product that later rises into the top N.
    """
    pipe = r.pipeline(transaction=False)
    touched: set[str] = set()
    windows: set[int] = set()
    n = 0

    def flush() -> None:
        for w in windows:
            pipe.zadd(ACTIVE_WINDOWS, {str(w): w})
        if windows:
            pipe.expire(ACTIVE_WINDOWS, WINDOW_TTL)
        for key in touched:
            pipe.expire(key, WINDOW_TTL)
        pipe.execute()
        touched.clear()
        windows.clear()

    for row in rows:
        end, pid, score = int(row.window_end), str(row.product_id), float(row.score)
        windows.add(end)
        for key in (window_cat_key(row.category_id, end), window_global_key(end)):
            pipe.zincrby(key, score, pid)
            touched.add(key)
        cats_key = window_categories_key(end)
        pipe.sadd(cats_key, int(row.category_id))
        touched.add(cats_key)
        n += 1
        if n % flush_every == 0:
            flush()
    if touched or windows:
        flush()
    return n


def evict_expired_windows(r, keep_from_end: int) -> int:
    """UNLINK internal trend windows with window_end < keep_from_end. Returns keys removed."""
    expired = [int(w) for w in r.zrangebyscore(ACTIVE_WINDOWS, "-inf", int(keep_from_end) - 1)]
    if not expired:
        return 0
    removed = 0
    for w in expired:
        cats = [int(c) for c in r.smembers(window_categories_key(w))]
        keys = [window_global_key(w), window_categories_key(w)] + [window_cat_key(c, w) for c in cats]
        for start in range(0, len(keys), 1000):
            removed += r.unlink(*keys[start:start + 1000])
        r.zrem(ACTIVE_WINDOWS, str(w))
    return removed


def publish(
    window_end: int,
    categories: Iterable[int],
    r,
    top_n: int = TREND_TOP_N,
    touched_windows: Optional[Iterable[int]] = None,
) -> Optional[int]:
    """Copy the active window to the contract keys.

    - If a newer window is already published:
        * republish that published window when it was touched by late events in
          this batch (touched_windows contains current_published_end);
        * otherwise skip and return None.
    - When rolling over to a newer window, UNLINK stale trend:cat:{c} keys for
      categories that dropped out so the API falls back cleanly to pop:cat:{c}.
    """
    current_raw = r.get(PUBLISHED_END)
    current = int(current_raw) if current_raw is not None else None
    target_end = int(window_end)

    if current is not None and current > target_end:
        touched_set = {int(w) for w in touched_windows} if touched_windows is not None else set()
        if current in touched_set:
            target_end = current
        else:
            return None

    new_cats = {int(c) for c in categories}
    new_cats |= {int(c) for c in r.smembers(window_categories_key(target_end))}
    prev_cats = {int(c) for c in r.smembers(PUBLISHED_CATS)}
    dropped_cats = (prev_cats - new_cats) if (current is not None and target_end > current) else set()

    ttl = rk.TTL["trend"]
    pipe = r.pipeline(transaction=True)
    targets = [(rk.trend_cat(c), window_cat_key(c, target_end)) for c in new_cats]
    targets.append((rk.TREND_GLOBAL, window_global_key(target_end)))
    for dest, src in targets:
        pipe.zunionstore(dest, [src])           # overwrites dest atomically
        pipe.zremrangebyrank(dest, 0, -(top_n + 1))
        pipe.expire(dest, ttl)
    if dropped_cats:
        pipe.unlink(*(rk.trend_cat(c) for c in dropped_cats))
    pipe.delete(PUBLISHED_CATS)
    if new_cats:
        pipe.sadd(PUBLISHED_CATS, *new_cats)
        pipe.expire(PUBLISHED_CATS, WINDOW_TTL)
    pipe.set(PUBLISHED_END, target_end)
    pipe.execute()
    return target_end
