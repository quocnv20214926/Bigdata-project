"""Unit tests for the Redis sinks (no Spark). Run: python -m pytest streaming/tests -q"""

from __future__ import annotations

import math
from collections import namedtuple

import fakeredis
import pytest

from common import redis_keys as rk
from streaming.sinks import cooc, trending
from streaming.sinks.user_state import write_user_state

Ev = namedtuple("Ev", "user_id product_id event_type epoch user_session")
Tr = namedtuple("Tr", "window_end category_id product_id score")


@pytest.fixture()
def r():
    return fakeredis.FakeRedis(decode_responses=True)


# ---- user state (week 3, contract 1.1.0: ZSETs) ---------------------------

def test_recent_keeps_newest_and_is_idempotent(r):
    rows = [Ev(1, 100 + i, "view", 1_570_000_000 + i, "s") for i in range(25)]
    write_user_state(rows, r, recent_n=20, flush_every=7)
    write_user_state(rows, r, recent_n=20)                       # replayed batch
    newest = [rk.decode_recent(m) for m in r.zrevrange(rk.user_recent(1), 0, -1)]
    assert len(newest) == 20
    assert newest[0] == (124, "view", 1_570_000_024) and newest[-1][0] == 105
    assert 0 < r.ttl(rk.user_recent(1)) <= rk.TTL["user:recent"]


def test_bought_zset_keeps_latest_purchase(r):
    write_user_state([Ev(7, 5, "purchase", 30, "s"), Ev(7, 5, "purchase", 10, "s"),
                      Ev(7, 9, "cart", 40, "s"), Ev(8, 5, "view", 50, "s")], r)
    assert r.zrange(rk.user_bought(7), 0, -1, withscores=True) == [("5", 30.0)]
    assert r.zscore(rk.user_bought(7), "9") is None               # cart is not a purchase
    assert not r.exists(rk.user_bought(8))
    assert 0 < r.ttl(rk.user_bought(7)) <= rk.TTL["user:bought"]


# ---- co-occurrence (week 4) ----------------------------------------------

def sim(r, i):
    return {int(j): s for j, s in r.zrange(rk.sim_cooc(i), 0, -1, withscores=True)}


def test_cooc_counts_and_normalisation(r):
    # session a: 1 2 3 ; session b: 1 2 ; session c: 1 4
    rows = [Ev(1, 1, "view", 1, "a"), Ev(1, 2, "view", 2, "a"), Ev(1, 3, "view", 3, "a"),
            Ev(2, 1, "view", 1, "b"), Ev(2, 2, "view", 2, "b"),
            Ev(3, 1, "view", 1, "c"), Ev(3, 4, "cart", 2, "c")]
    cooc.write_partition_cooc(rows, r)
    day = cooc.day_bucket_of(1)
    assert r.hgetall(cooc.count_key(day)) == {"1": "3", "2": "2", "3": "1", "4": "1"}
    assert r.hgetall(cooc.pair_key(1, day)) == {"2": "2", "3": "1", "4": "1"}
    s1 = sim(r, 1)
    assert s1[2] == pytest.approx(2 / math.sqrt(3 * 2))          # cooc / sqrt(cnt_i * cnt_j)
    assert s1[3] == pytest.approx(1 / math.sqrt(3))
    assert max(s1, key=s1.get) == 2
    assert 0 < r.ttl(rk.sim_cooc(1)) <= rk.TTL["sim:cooc"]
    # Both numerator and denominator share a finite TTL (compatible with volatile-lru).
    assert 0 < r.ttl(cooc.pair_key(1, day)) <= cooc.COOC_BUCKET_TTL
    assert 0 < r.ttl(cooc.count_key(day)) <= cooc.COOC_BUCKET_TTL


def test_cooc_revisit_counts_once_and_session_continues_across_batches(r):
    cooc.write_partition_cooc([Ev(1, 1, "view", 1, "a"), Ev(1, 2, "view", 2, "a"),
                               Ev(1, 1, "view", 3, "a"), Ev(1, 2, "view", 4, "a")], r)
    day = cooc.day_bucket_of(1)
    assert r.hget(cooc.pair_key(1, day), "2") == "1" and r.hget(cooc.count_key(day), "1") == "1"
    assert sim(r, 1) == {2: pytest.approx(1.0)}
    # next micro-batch, same session: 3 pairs with 2 and 1 (window loaded from Redis)
    cooc.write_partition_cooc([Ev(1, 3, "view", 5, "a")], r)
    assert set(sim(r, 3)) == {1, 2}
    assert r.lrange(cooc.session_key("a"), 0, -1) == ["3", "2", "1"]


def test_cooc_window_size_and_missing_session(r):
    rows = [Ev(1, p, "view", p, "a") for p in range(1, 13)] + [Ev(1, 99, "view", 20, None)]
    touched = cooc.update_cooc(rows, r, window=10)
    day = cooc.day_bucket_of(1)
    assert 99 not in touched                                     # no session -> ignored
    assert r.hget(cooc.pair_key(12, day), "1") is None           # 1 left the window of 10
    assert r.hget(cooc.pair_key(12, day), "2") == "1"
    assert r.llen(cooc.session_key("a")) == 10


def test_cooc_daily_buckets_evict_old_days_and_cap_raw_pairs(r):
    day1_epoch = 1_569_888_000   # 2019-10-01T00:00:00Z
    day10_epoch = day1_epoch + 9 * rk.DAY  # 2019-10-10 (horizon 7 -> 20191001 evicted)
    cooc.write_partition_cooc([Ev(1, 10, "view", day1_epoch, "s1"),
                               Ev(1, 20, "view", day1_epoch + 1, "s1")], r, horizon_days=7)
    d1 = cooc.day_bucket_of(day1_epoch)
    assert r.exists(cooc.count_key(d1)) and r.exists(cooc.pair_key(10, d1))
    # Advance event time by 9 days: day 1 bucket must be evicted in event time.
    cooc.write_partition_cooc([Ev(2, 30, "view", day10_epoch, "s2"),
                               Ev(2, 40, "view", day10_epoch + 1, "s2")], r, horizon_days=7)
    assert not r.exists(cooc.count_key(d1))
    assert not r.exists(cooc.pair_key(10, d1))
    # Bounded hash cap: 8 neighbours with max_raw_pairs=3 (prune triggers > 6) -> trimmed to 3.
    rows = [Ev(3, 100, "view", day10_epoch + 10, "s3")]
    for idx, p in enumerate(range(101, 109), 1):
        rows.append(Ev(3, p, "view", day10_epoch + 10 + idx, "s3"))
    cooc.write_partition_cooc(rows, r, max_raw_pairs=3, horizon_days=7)
    d10 = cooc.day_bucket_of(day10_epoch)
    assert r.hlen(cooc.pair_key(100, d10)) <= 3


def test_cooc_three_phase_matches_single_process():
    # Two user partitions share hot product 1; 3-phase aggregation must match single-process exactly.
    part1 = [Ev(1, 1, "view", 1000, "a"), Ev(1, 2, "view", 1001, "a"), Ev(1, 3, "view", 1002, "a")]
    part2 = [Ev(2, 1, "view", 1003, "b"), Ev(2, 2, "view", 1004, "b")]

    r_ref = fakeredis.FakeRedis(decode_responses=True)
    cooc.write_partition_cooc(part1 + part2, r_ref)

    r_3p = fakeredis.FakeRedis(decode_responses=True)
    c1, p1 = cooc.extract_session_deltas(part1, r_3p)
    c2, p2 = cooc.extract_session_deltas(part2, r_3p)
    merged_cnt = {}
    for d in (c1, c2):
        for k, v in d.items():
            merged_cnt[k] = merged_cnt.get(k, 0) + v
    cooc.apply_count_deltas(merged_cnt, r_3p)
    directed = []
    for d in (p1, p2):
        for (day, lo, hi), v in d.items():
            directed.append((lo, day, hi, v))
            directed.append((hi, day, lo, v))
    # Partition directed records strictly by product_id (as Spark partitionBy does).
    for pid in {x[0] for x in directed}:
        cooc.apply_product_pair_deltas_and_refresh([x for x in directed if x[0] == pid], r_3p)

    for pid in (1, 2, 3):
        assert sim(r_3p, pid) == pytest.approx(sim(r_ref, pid))


def test_cooc_top_n(r):
    rows = [Ev(1, 0, "view", 0, "s")] + [Ev(1, p, "view", p, "s") for p in range(1, 9)]
    cooc.update_cooc(rows, r, window=10)
    cooc.refresh_similarity([0], r, top_n=3)
    assert r.zcard(rk.sim_cooc(0)) == 3


# ---- trending (week 4) -----------------------------------------------------

def test_current_window_is_the_hour_before_the_newest_event():
    assert trending.duration_seconds("1 hour") == 3600 and trending.duration_seconds("5 minutes") == 300
    # newest event at 10:06 -> windows end at 10:10 ... 11:05; the last hour is [09:10, 10:10)
    assert trending.current_window_end(11 * 3600 + 300, 3600, 300) == 10 * 3600 + 600


def test_trending_publishes_window_and_all_its_categories_on_rollover(r):
    rows = [Tr(3600, 10, 1, 5.0), Tr(3600, 10, 2, 1.0), Tr(3600, 20, 3, 3.0),
            Tr(3900, 10, 1, 6.0), Tr(3900, 10, 2, 4.0), Tr(3900, 20, 3, 2.0)]
    trending.write_window_totals(rows, r)
    assert trending.publish(3600, {10}, r) == 3600
    assert r.zrevrange(rk.trend_cat(10), 0, -1, withscores=True) == [("1", 5.0), ("2", 1.0)]
    assert r.zrevrange(rk.TREND_GLOBAL, 0, 0) == ["1"]
    # window moves on, only category 10 had events in this batch: 20 is republished too
    assert trending.publish(3900, {10}, r) == 3900
    assert r.zrevrange(rk.trend_cat(10), 0, -1, withscores=True) == [("1", 6.0), ("2", 4.0)]
    assert r.zscore(rk.trend_cat(20), "3") == 2.0
    assert 0 < r.ttl(rk.trend_cat(10)) <= rk.TTL["trend"]


def test_trending_totals_are_idempotent_and_late_windows_not_published(r):
    trending.write_window_totals([Tr(3900, 10, 1, 6.0)], r)
    trending.write_window_totals([Tr(3900, 10, 1, 6.0)], r)     # replay: same total, not 12
    trending.write_window_totals([Tr(3900, 10, 1, 2.0)], r)     # stale value cannot lower it
    assert r.zscore(trending.window_cat_key(10, 3900), "1") == 6.0
    trending.publish(3900, {10}, r)
    assert trending.publish(3600, {10}, r) is None               # older window: skipped
    assert r.get(trending.PUBLISHED_END) == "3900"


def test_trending_increments_accumulate_across_batches(r):
    trending.write_window_increments([Tr(3900, 10, 1, 2.0)], r)
    trending.write_window_increments([Tr(3900, 10, 1, 3.0), Tr(3900, 20, 1, 1.0)], r)
    assert r.zscore(trending.window_cat_key(10, 3900), "1") == 5.0
    assert r.zscore(trending.window_global_key(3900), "1") == 6.0
    trending.publish(3900, (), r)
    assert r.zscore(rk.trend_cat(10), "1") == 5.0
    assert r.zscore(rk.trend_cat(20), "1") == 1.0


def test_trending_trim_keeps_top(r):
    trending.write_window_totals([Tr(60, 1, p, float(p)) for p in range(10)], r, keep=3)
    assert r.zrange(trending.window_cat_key(1, 60), 0, -1) == ["7", "8", "9"]
    trending.publish(60, {1}, r, top_n=2)
    assert r.zrevrange(rk.trend_cat(1), 0, -1) == ["9", "8"]


def test_trending_event_time_eviction_late_republish_and_stale_category_drop(r):
    # Window 3600 has categories 10 and 20; window 3900 has only category 10.
    trending.write_window_increments([Tr(3600, 10, 1, 2.0), Tr(3600, 20, 2, 5.0)], r)
    assert trending.publish(3600, (), r) == 3600
    assert r.zscore(rk.trend_cat(20), "2") == 5.0

    # Rollover to 3900: category 20 had 0 events -> stale trend:cat:20 must be removed.
    trending.write_window_increments([Tr(3900, 10, 1, 4.0)], r)
    assert trending.publish(3900, (), r) == 3900
    assert r.zscore(rk.trend_cat(10), "1") == 4.0
    assert not r.exists(rk.trend_cat(20))

    # Late event touches both 3600 and currently-published 3900 (candidate end=3600 < 3900):
    # because 3900 is in touched_windows, publish() must republish 3900!
    trending.write_window_increments([Tr(3600, 10, 1, 1.0), Tr(3900, 10, 1, 3.0)], r)
    assert trending.publish(3600, (), r, touched_windows={3600, 3900}) == 3900
    assert r.zscore(rk.trend_cat(10), "1") == 7.0

    # Event-time eviction removes internal keys for window 3600 while keeping 3900.
    removed = trending.evict_expired_windows(r, keep_from_end=3900)
    assert removed > 0
    assert not r.exists(trending.window_global_key(3600))
    assert not r.exists(trending.window_cat_key(10, 3600))
    assert r.exists(trending.window_global_key(3900))


# ---- rec:rt (week 5) ---------------------------------------------------------

from common.scoring import time_decay  # noqa: E402
from streaming.sinks import products, realtime  # noqa: E402

HL = 1800  # 30 min half-life


def test_realtime_propagates_weighted_similarity(r):
    r.zadd(rk.sim_cooc(1), {"2": 0.5, "3": 0.25})
    realtime.update_realtime([Ev(7, 1, "cart", 1000, "s")], r, half_life=HL)
    assert dict(r.zrevrange(rk.rec_rt(7), 0, -1, withscores=True)) == {"2": 1.5, "3": 0.75}   # w_cart = 3
    assert r.get(realtime.ref_key(7)) == "1000"
    assert 0 < r.ttl(rk.rec_rt(7)) <= rk.TTL["rec:rt"]


def test_realtime_decays_old_scores_before_adding(r):
    r.zadd(rk.sim_cooc(1), {"2": 1.0})
    r.zadd(rk.sim_cooc(5), {"6": 1.0})
    realtime.update_realtime([Ev(7, 1, "view", 0, "s")], r, half_life=HL)
    # 30 minutes later (one half-life), in a new micro-batch
    realtime.update_realtime([Ev(7, 5, "view", HL, "s")], r, half_life=HL)
    scores = dict(r.zrange(rk.rec_rt(7), 0, -1, withscores=True))
    assert scores["2"] == pytest.approx(0.5) and scores["6"] == pytest.approx(1.0)
    assert r.get(realtime.ref_key(7)) == str(HL)


def test_realtime_late_event_and_same_batch_order(r):
    r.zadd(rk.sim_cooc(1), {"2": 1.0})
    # two events of one user in one batch, given out of order: sorted by time
    realtime.update_realtime([Ev(7, 1, "view", HL, "s"), Ev(7, 1, "view", 0, "s")], r, half_life=HL)
    assert r.zscore(rk.rec_rt(7), "2") == pytest.approx(1.0 * time_decay(HL, HL) + 1.0)
    # a late event (older than the reference) adds a decayed increment
    realtime.update_realtime([Ev(7, 1, "purchase", 0, "s")], r, half_life=HL)
    assert r.zscore(rk.rec_rt(7), "2") == pytest.approx(1.5 + 5 * 0.5)


def test_realtime_top_n_and_no_neighbours(r):
    r.zadd(rk.sim_cooc(1), {str(j): j / 10 for j in range(2, 12)})
    realtime.update_realtime([Ev(7, 1, "view", 0, "s"), Ev(8, 99, "view", 0, "s")], r, top_n=3)
    assert r.zrevrange(rk.rec_rt(7), 0, -1) == ["11", "10", "9"]
    assert not r.exists(rk.rec_rt(8))                    # product without sim:cooc


Pr = namedtuple("Pr", "product_id category_id category_code brand price")


def test_products_keep_latest_attributes(r):
    products.write_products([Pr(1, 10, None, "apple", 999.0), Pr(1, 10, "electronics.smartphone", "apple", 949.0)], r)
    assert r.hgetall(products.product_key(1)) == {"category_id": "10", "category_code": "electronics.smartphone",
                                                  "brand": "apple", "price": "949.0"}


def test_products_out_of_order_keeps_highest_epoch(r):
    PrE = namedtuple("PrE", "product_id category_id category_code brand price epoch")
    products.write_products([
        PrE(1, 10, "electronics.smartphone", "apple", 949.0, 200),
        PrE(1, 10, "electronics.smartphone", "apple", 999.0, 100),
    ], r)
    assert r.hget(products.product_key(1), "price") == "949.0"


def test_realtime_similarity_sources(r):
    r.zadd(rk.sim_cooc(1), {"2": 0.8, "3": 0.4})
    r.zadd(rk.sim_item(1), {"3": 0.6, "4": 0.9})
    got = {}
    for source in ("cooc", "item", "hybrid"):
        r.delete(rk.rec_rt(7), realtime.ref_key(7))
        realtime.update_realtime([Ev(7, 1, "view", 0, "s")], r, similarity=source)
        got[source] = {int(p): s for p, s in r.zrange(rk.rec_rt(7), 0, -1, withscores=True)}
    assert got["cooc"] == {2: 0.8, 3: 0.4}
    assert got["item"] == {3: 0.6, 4: 0.9}
    assert got["hybrid"] == pytest.approx({2: 0.4, 3: 0.5, 4: 0.45})   # in both lists ranks first


def test_combine_neighbours_rejects_unknown_source():
    with pytest.raises(ValueError):
        realtime.combine_neighbours({}, {}, "als", 5)
