"""A partially written Redis batch must never be replayed silently."""

import fakeredis
import pytest

from streaming.recovery import active_batch_key, begin_events_batch, last_batch_key
from streaming.reset_speed import speed_keys


def test_completed_batch_is_skipped():
    r = fakeredis.FakeRedis(decode_responses=True)
    assert begin_events_batch(r, "q", 3)
    with r.pipeline(transaction=True) as pipe:
        pipe.set(last_batch_key("q"), 3)
        pipe.delete(active_batch_key("q"))
        pipe.execute()
    assert not begin_events_batch(r, "q", 3)
    assert begin_events_batch(r, "q", 4)


def test_active_batch_blocks_replay_after_crash():
    r = fakeredis.FakeRedis(decode_responses=True)
    assert begin_events_batch(r, "q", 3)
    assert r.hget("rt:meta:stream", "events_recovery_blocked") == "0"
    r.hincrby("rt:cooc:1", "2", 1)  # a partition wrote before the crash
    with pytest.raises(RuntimeError, match="partially written"):
        begin_events_batch(r, "q", 3)
    assert r.hget("rt:meta:stream", "events_recovery_blocked") == "1"
    assert r.hget("rt:cooc:1", "2") == "1"


def test_partial_batch_rebuild_keeps_batch_layer():
    r = fakeredis.FakeRedis(decode_responses=True)
    r.zadd("rec:batch:7", {"20": 0.8})
    assert begin_events_batch(r, "old-query", 4)
    r.hincrby("rt:cooc:1", "2", 1)  # simulated crash after a partition write
    with pytest.raises(RuntimeError, match="partially written"):
        begin_events_batch(r, "old-query", 4)
    keys = list(speed_keys(r))
    r.delete(*keys)
    assert r.zscore("rec:batch:7", "20") == 0.8
    assert r.hget("rt:cooc:1", "2") is None
    assert begin_events_batch(r, "new-query", 0)  # fresh Spark checkpoint
