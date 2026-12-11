"""Sink: session co-occurrence similarity sim:cooc (week 4, hardened for scale & concurrency).

Definition (docs/plan.md, section 3.2):
  - For each session, keep the last settings.session_window (10) DISTINCT
    products, newest first.
  - When a product i enters that window (it is not already in it):
        cnt(i)    += 1
        cooc(i,j) += 1   for every product j already in the window
    A product that is viewed again while still in the window only moves to
    the front; nothing is counted.
  - sim(i, j) = cooc(i, j) / sqrt(cnt(i) * cnt(j))   (common.scoring.cooc_similarity)
  - sim:cooc:{i} = top settings.sim_top_n (50) products j by sim(i, j).

Memory & concurrency design (fixes unbounded Redis state and cross-partition races):
  1. Daily event-time buckets (COOC_HORIZON_DAYS, default 7):
       rt:cooc:cnt:{YYYYMMDD}         HASH  i -> cnt(i), TTL (horizon + 1) days
       rt:cooc:pair:{YYYYMMDD}:{i}    HASH  j -> cooc(i, j), TTL (horizon + 1) days
       rt:cooc:day_prods:{YYYYMMDD}   SET   product ids seen that day, TTL (horizon + 1) days
       rt:cooc:active_days            ZSET  YYYYMMDD -> day epoch
     Numerator and denominator share the exact same sliding horizon, AND every
     internal key carries a TTL compatible with Redis volatile-lru.
  2. Event-time eviction: when the stream clock advances past COOC_HORIZON_DAYS,
     expired day buckets are UNLINKed immediately (even at --speed 60 replay).
  3. Bounded raw hash size (COOC_MAX_RAW_PAIRS, default 500): popular products
     prune low-count tail pairs once a bucket hash grows past 2x the cap so
     HGETALL stays O(500) and never blocks the single-threaded serving Redis.
  4. Partition-aligned Spark execution (3-phase foreachBatch in streaming/main.py):
     - Phase 1 (partitioned by user_id): extract_session_deltas() updates
       rt:sess:{session} and returns (cnt_deltas, pair_deltas) without touching
       shared product hashes.
     - Phase 2A: apply_count_deltas() writes all cnt(i) increments first so
       denominators are 100% consistent across every neighbour j.
     - Phase 2B (partitioned by product_id): apply_product_pair_deltas_and_refresh()
       applies each product's pair deltas and refreshes sim:cooc:{i} EXACTLY ONCE
       per micro-batch (zero write amplification, zero stale overwrite).

Legacy single-process helpers (update_cooc / write_partition_cooc) remain
available for replay_eval.py and unit tests; when rows lack an epoch field they
fall back to the unbucketed keys (still bounded with TTL).
"""

from __future__ import annotations

import heapq
import os
from collections import defaultdict
from datetime import datetime, timezone
from typing import Iterable, Mapping

from common import redis_keys as rk
from common.config import settings
from common.scoring import cooc_similarity

SESSION_TTL = 2 * rk.HOUR
COUNT_KEY = "rt:cooc:cnt"
ACTIVE_DAYS_KEY = "rt:cooc:active_days"

COOC_HORIZON_DAYS = int(os.getenv("COOC_HORIZON_DAYS", "7"))
COOC_BUCKET_TTL = (COOC_HORIZON_DAYS + 1) * rk.DAY
COOC_MAX_RAW_PAIRS = int(os.getenv("COOC_MAX_RAW_PAIRS", "500"))


def session_key(user_session: str) -> str:
    return f"rt:sess:{user_session}"


def day_bucket_of(epoch: int | None) -> str:
    """UTC YYYYMMDD bucket from epoch seconds, or 'all' when epoch is absent."""
    if epoch is None:
        return "all"
    return datetime.fromtimestamp(int(epoch), timezone.utc).strftime("%Y%m%d")


def day_epoch_of(day: str) -> int:
    return int(datetime.strptime(day, "%Y%m%d").replace(tzinfo=timezone.utc).timestamp())


def count_key(day: str | None = None) -> str:
    if day in (None, "all"):
        return COUNT_KEY
    return f"rt:cooc:cnt:{day}"


def pair_key(product_id: int, day: str | None = None) -> str:
    if day in (None, "all"):
        return f"rt:cooc:{product_id}"
    return f"rt:cooc:pair:{day}:{product_id}"


def day_products_key(day: str) -> str:
    return f"rt:cooc:day_prods:{day}"


# ---- Phase 1: user-partitioned session walk ---------------------------------

def extract_session_deltas(
    rows: Iterable,
    r,
    window: int = settings.session_window,
) -> tuple[dict[tuple[str, int], int], dict[tuple[str, int, int], int]]:
    """Update per-session windows in Redis and return aggregated (cnt_deltas, pair_deltas).

    rows: events ordered by time within each session (fields user_session, product_id, optional epoch).
    Returns:
      cnt_deltas:  {(day, product_id): delta}
      pair_deltas: {(day, lo_pid, hi_pid): delta}  (undirected canonical pairs, lo < hi)
    """
    rows = [row for row in rows if row.user_session]
    if not rows:
        return {}, {}

    # 1. Load the stored window of every session in this partition (one round trip).
    sessions = list(dict.fromkeys(row.user_session for row in rows))
    pipe = r.pipeline(transaction=False)
    for s in sessions:
        pipe.lrange(session_key(s), 0, window - 1)
    history = {s: [int(x) for x in h] for s, h in zip(sessions, pipe.execute())}

    # 2. Walk events and accumulate deltas locally.
    cnt_deltas: dict[tuple[str, int], int] = defaultdict(int)
    pair_deltas: dict[tuple[str, int, int], int] = defaultdict(int)
    changed: set[str] = set()

    for row in rows:
        s, pid = row.user_session, int(row.product_id)
        prev = history[s]
        if pid in prev:                       # revisit: move to the front, count nothing
            if prev[0] != pid:
                prev.remove(pid)
                prev.insert(0, pid)
                changed.add(s)
            continue
        day = day_bucket_of(getattr(row, "epoch", None))
        cnt_deltas[(day, pid)] += 1
        for j in prev:
            lo, hi = (pid, j) if pid < j else (j, pid)
            pair_deltas[(day, lo, hi)] += 1
        prev.insert(0, pid)
        del prev[window:]
        changed.add(s)

    # 3. Persist updated session windows back to Redis.
    if changed:
        pipe = r.pipeline(transaction=False)
        for s in changed:
            key = session_key(s)
            pipe.delete(key)
            pipe.rpush(key, *history[s])
            pipe.expire(key, SESSION_TTL)
        pipe.execute()

    return dict(cnt_deltas), dict(pair_deltas)


# ---- Phase 2A: count updates & event-time bucket eviction -------------------

def apply_count_deltas(
    cnt_deltas: Mapping[tuple[str, int], int],
    r,
    bucket_ttl: int = COOC_BUCKET_TTL,
) -> set[str]:
    """Apply aggregated item counts {(day, pid): delta} to Redis. Returns touched day buckets."""
    if not cnt_deltas:
        return set()
    pipe = r.pipeline(transaction=False)
    days: set[str] = set()
    for (day, pid), delta in cnt_deltas.items():
        if delta <= 0:
            continue
        ckey = count_key(day)
        pipe.hincrby(ckey, pid, int(delta))
        days.add(day)
    for day in days:
        pipe.expire(count_key(day), bucket_ttl)
        if day != "all":
            pipe.zadd(ACTIVE_DAYS_KEY, {day: day_epoch_of(day)})
            pipe.expire(ACTIVE_DAYS_KEY, bucket_ttl)
    pipe.execute()
    return days


def active_day_buckets(r, current_day: str | None = None, horizon_days: int = COOC_HORIZON_DAYS) -> list[str]:
    """Return active YYYYMMDD buckets within the sliding horizon (or ['all'] if unbucketed)."""
    raw = r.zrange(ACTIVE_DAYS_KEY, 0, -1, withscores=True)
    if not raw:
        return ["all"]
    max_epoch = day_epoch_of(current_day) if current_day and current_day != "all" else max(int(s) for _, s in raw)
    cutoff = max_epoch - (max(1, horizon_days) - 1) * rk.DAY
    days = [d for d, score in raw if int(score) >= cutoff]
    return days or ["all"]


def evict_old_buckets(r, current_day: str | None = None, horizon_days: int = COOC_HORIZON_DAYS) -> int:
    """UNLINK daily cooc buckets older than horizon_days in event-time. Returns keys removed."""
    raw = r.zrange(ACTIVE_DAYS_KEY, 0, -1, withscores=True)
    if not raw:
        return 0
    max_epoch = day_epoch_of(current_day) if current_day and current_day != "all" else max(int(s) for _, s in raw)
    cutoff = max_epoch - (max(1, horizon_days) - 1) * rk.DAY
    expired = [d for d, score in raw if int(score) < cutoff]
    if not expired:
        return 0

    removed = 0
    for day in expired:
        prods = list(r.smembers(day_products_key(day)))
        keys = [count_key(day), day_products_key(day)] + [pair_key(int(p), day) for p in prods]
        for start in range(0, len(keys), 1000):
            removed += r.unlink(*keys[start:start + 1000])
        r.zrem(ACTIVE_DAYS_KEY, day)
    return removed


# ---- Phase 2B: product-partitioned pair updates & single-pass refresh -------

def _prune_pair_hashes(
    day_pairs: dict[tuple[str, int], dict[str, str]],
    r,
    max_raw_pairs: int = COOC_MAX_RAW_PAIRS,
) -> int:
    """Trim any pair hash exceeding 2 * max_raw_pairs down to top max_raw_pairs by count."""
    if max_raw_pairs <= 0:
        return 0
    threshold = max_raw_pairs * 2
    pipe = r.pipeline(transaction=False)
    pruned = 0
    for (day, pid), mapping in day_pairs.items():
        if len(mapping) <= threshold:
            continue
        keep = {j for j, _ in heapq.nlargest(max_raw_pairs, mapping.items(), key=lambda kv: float(kv[1]))}
        drop = [j for j in mapping if j not in keep]
        if drop:
            pipe.hdel(pair_key(pid, day), *drop)
            for j in drop:
                mapping.pop(j, None)
            pruned += len(drop)
    if pruned:
        pipe.execute()
    return pruned


def apply_product_pair_deltas_and_refresh(
    directed_deltas: Iterable[tuple[int, str, int, int]],
    r,
    active_days: list[str] | None = None,
    top_n: int = settings.sim_top_n,
    max_raw_pairs: int = COOC_MAX_RAW_PAIRS,
    bucket_ttl: int = COOC_BUCKET_TTL,
) -> int:
    """Apply directed pair deltas (pid, day, neighbour_id, delta) for one product partition,
    then refresh sim:cooc:{pid} once per product.

    All deltas for a given product_id must belong to the same partition so no two
    tasks ever write or refresh the same product concurrently.
    """
    grouped: dict[tuple[str, int], dict[int, int]] = defaultdict(lambda: defaultdict(int))
    touched_products: set[int] = set()
    touched_days: set[str] = set()

    for pid, day, neighbour, delta in directed_deltas:
        if delta <= 0:
            continue
        p, j = int(pid), int(neighbour)
        grouped[(day, p)][j] += int(delta)
        touched_products.add(p)
        touched_days.add(day)

    if not touched_products:
        return 0

    pipe = r.pipeline(transaction=False)
    for (day, pid), nbrs in grouped.items():
        pkey = pair_key(pid, day)
        for j, delta in nbrs.items():
            pipe.hincrby(pkey, j, delta)
        pipe.expire(pkey, bucket_ttl)
        if day != "all":
            pipe.sadd(day_products_key(day), pid)
    for day in touched_days:
        if day != "all":
            pipe.expire(day_products_key(day), bucket_ttl)
    pipe.execute()

    return refresh_similarity(
        touched_products,
        r,
        top_n=top_n,
        active_days=active_days,
        max_raw_pairs=max_raw_pairs,
    )


def refresh_similarity(
    products: Iterable[int],
    r,
    top_n: int = settings.sim_top_n,
    chunk: int = 500,
    active_days: list[str] | None = None,
    max_raw_pairs: int = COOC_MAX_RAW_PAIRS,
) -> int:
    """Recompute sim:cooc:{i} for the given products across active daily buckets.

    Returns the number of sim:cooc keys written.
    """
    products = list(dict.fromkeys(int(p) for p in products))
    if not products:
        return 0
    days = list(active_days) if active_days else active_day_buckets(r)
    written = 0

    for start in range(0, len(products), chunk):
        part = products[start:start + chunk]

        # 1. Read pair hashes across all active day buckets in one round trip.
        pipe = r.pipeline(transaction=False)
        for p in part:
            for day in days:
                pipe.hgetall(pair_key(p, day))
        raw_hashes = pipe.execute()

        day_hashes: dict[tuple[str, int], dict[str, str]] = {}
        merged_pairs: dict[int, dict[int, float]] = {}
        idx = 0
        for p in part:
            acc: dict[int, float] = defaultdict(float)
            for day in days:
                h = raw_hashes[idx]
                idx += 1
                if h:
                    day_hashes[(day, p)] = h
                    for j, c in h.items():
                        acc[int(j)] += float(c)
            merged_pairs[p] = dict(acc)

        # Bound per-bucket hash size so HGETALL stays O(max_raw_pairs).
        _prune_pair_hashes(day_hashes, r, max_raw_pairs=max_raw_pairs)

        # 2. Read item counts across the EXACT same active day buckets.
        ids = list(dict.fromkeys(part + [j for h in merged_pairs.values() for j in h]))
        counts: dict[int, float] = defaultdict(float)
        for s in range(0, len(ids), 5000):
            sub = ids[s:s + 5000]
            pipe = r.pipeline(transaction=False)
            for day in days:
                pipe.hmget(count_key(day), sub)
            for day_vals in pipe.execute():
                for i, c in zip(sub, day_vals):
                    if c:
                        counts[i] += float(c)

        # 3. MULTI/EXEC: readers never see a sim:cooc key between DEL and ZADD.
        pipe = r.pipeline(transaction=True)
        for p in part:
            scores = {
                j: min(1.0, cooc_similarity(c, counts.get(p, 0.0), counts.get(j, 0.0)))
                for j, c in merged_pairs[p].items()
            }
            top = heapq.nlargest(top_n, scores.items(), key=lambda kv: kv[1])
            key = rk.sim_cooc(p)
            pipe.delete(key)
            if top:
                pipe.zadd(key, {str(j): round(s, 6) for j, s in top})
                pipe.expire(key, rk.TTL["sim:cooc"])
                written += 1
        pipe.execute()

    return written


# ---- Single-process wrappers (used by replay_eval.py & unit tests) ----------

def update_cooc(
    rows: Iterable,
    r,
    window: int = settings.session_window,
    bucket_ttl: int = COOC_BUCKET_TTL,
    horizon_days: int = COOC_HORIZON_DAYS,
) -> set[int]:
    """Single-process update: walk sessions, apply counts + pair deltas, evict expired buckets.

    Returns the product ids whose counts changed (their sim:cooc must be refreshed).
    """
    cnt_deltas, pair_deltas = extract_session_deltas(rows, r, window=window)
    if not cnt_deltas and not pair_deltas:
        return set()

    days = apply_count_deltas(cnt_deltas, r, bucket_ttl=bucket_ttl)
    touched: set[int] = {pid for _, pid in cnt_deltas}
    pipe = r.pipeline(transaction=False)
    for (day, lo, hi), delta in pair_deltas.items():
        p_lo, p_hi = pair_key(lo, day), pair_key(hi, day)
        pipe.hincrby(p_lo, hi, delta)
        pipe.hincrby(p_hi, lo, delta)
        pipe.expire(p_lo, bucket_ttl)
        pipe.expire(p_hi, bucket_ttl)
        if day != "all":
            pipe.sadd(day_products_key(day), lo, hi)
        touched.add(lo)
        touched.add(hi)
    for day in days:
        if day != "all":
            pipe.expire(day_products_key(day), bucket_ttl)
    pipe.execute()

    real_days = [d for d in days if d != "all"]
    if real_days:
        evict_old_buckets(r, current_day=max(real_days), horizon_days=horizon_days)
    return touched


def write_partition_cooc(
    rows: Iterable,
    r,
    window: int = settings.session_window,
    top_n: int = settings.sim_top_n,
    max_raw_pairs: int = COOC_MAX_RAW_PAIRS,
    horizon_days: int = COOC_HORIZON_DAYS,
) -> int:
    """Count, then refresh the similarity of the touched products. Returns keys written."""
    touched = update_cooc(rows, r, window=window, horizon_days=horizon_days)
    return refresh_similarity(touched, r, top_n=top_n, max_raw_pairs=max_raw_pairs) if touched else 0
