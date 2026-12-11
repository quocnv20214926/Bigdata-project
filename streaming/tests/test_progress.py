import fakeredis

from streaming.monitoring.progress import META_KAFKA_OFFSETS, META_STREAM, record_progress
from streaming.recovery import batch_rows_key


def test_progress_counts_invalid_duplicate_and_late_once():
    r = fakeredis.FakeRedis(decode_responses=True)
    r.set(batch_rows_key("query-1", 3), 7)
    progress = {"name": "events", "id": "query-1", "batchId": 3,
                "numInputRows": 10,
                "observedMetrics": {"valid_events": {"rows": 9}},
                "stateOperators": [{"numRowsDroppedByWatermark": 1}],
                "sources": [{"endOffset": {"events": {"0": 15, "1": 22}}}]}
    record_progress(r, progress)
    record_progress(r, progress)
    assert r.hget(META_STREAM, "events_input_total_rows") == "10"
    assert r.hget(META_STREAM, "events_invalid_total_rows") == "1"
    assert r.hget(META_STREAM, "events_duplicate_total_rows") == "1"
    assert r.hget(META_STREAM, "events_late_total_rows") == "1"
    assert r.hgetall(META_KAFKA_OFFSETS) == {"0": "15", "1": "22"}


def test_progress_handles_zero_valid_rows():
    r = fakeredis.FakeRedis(decode_responses=True)
    r.set(batch_rows_key("query-1", 0), 0)
    record_progress(r, {"name": "events", "id": "query-1", "batchId": 0,
                        "numInputRows": 3,
                        "observedMetrics": {"valid_events": {"rows": 0}},
                        "stateOperators": []})
    assert r.hget(META_STREAM, "events_invalid_total_rows") == "3"
    assert r.hget(META_STREAM, "events_duplicate_total_rows") == "0"


def test_progress_can_arrive_after_next_batch_commits():
    r = fakeredis.FakeRedis(decode_responses=True)
    r.set(batch_rows_key("query-1", 3), 7)
    r.hset(META_STREAM, mapping={"events_batch_id": 4, "events_batch_rows": 9})
    record_progress(r, {"name": "events", "id": "query-1", "batchId": 3,
                        "numInputRows": 8,
                        "observedMetrics": {"valid_events": {"rows": 8}},
                        "stateOperators": []})
    assert r.hget(META_STREAM, "events_input_total_rows") == "8"
    assert r.hget(META_STREAM, "events_duplicate_total_rows") == "1"
