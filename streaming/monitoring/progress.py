"""Record Spark input quality and per-partition Kafka offsets after each micro-batch."""

from __future__ import annotations

import json
import logging

from streaming.recovery import batch_rows_key

try:
    from pyspark.sql.streaming import StreamingQueryListener
except ModuleNotFoundError:  # unit-test the Redis accounting without Spark installed
    StreamingQueryListener = object

log = logging.getLogger(__name__)
META_STREAM = "rt:meta:stream"
META_KAFKA_OFFSETS = "rt:meta:kafka_offsets"


def extract_kafka_end_offsets(progress: dict) -> dict[str, int]:
    """Parse Spark Structured Streaming sources[].endOffset -> {partition: offset}."""
    offsets: dict[str, int] = {}
    for src in progress.get("sources") or []:
        end_offset = src.get("endOffset")
        if isinstance(end_offset, str):
            try:
                end_offset = json.loads(end_offset)
            except ValueError:
                continue
        if not isinstance(end_offset, dict):
            continue
        # Kafka endOffset format: {"topic_name": {"0": 123, "1": 456}}
        for topic_map in end_offset.values():
            if isinstance(topic_map, dict):
                for part, off in topic_map.items():
                    if str(part).isdigit() and isinstance(off, (int, float)):
                        offsets[str(part)] = int(off)
    return offsets


def record_progress(r, progress: dict) -> None:
    if progress.get("name") != "events":
        return
    batch_id = int(progress["batchId"])
    query_id = progress["id"]
    key = f"rt:meta:last_progress:{query_id}"
    last = r.get(key)
    if last is not None and int(last) >= batch_id:
        return
    stored_rows = r.get(batch_rows_key(query_id, batch_id))
    if stored_rows is None:
        return  # sink commit is not visible yet, or this progress record expired
    input_rows = int(progress.get("numInputRows", 0))
    output_rows = int(stored_rows)
    valid = progress.get("observedMetrics", {}).get("valid_events", {}).get("rows")
    valid_rows = int(valid) if valid is not None else None
    late = sum(int(op.get("numRowsDroppedByWatermark", 0))
               for op in progress.get("stateOperators", []))
    filtered = max(0, input_rows - output_rows)
    invalid = max(0, input_rows - valid_rows) if valid_rows is not None else 0
    base_valid = valid_rows if valid_rows is not None else output_rows
    duplicates = max(0, base_valid - output_rows - late)
    kafka_offsets = extract_kafka_end_offsets(progress)

    pipe = r.pipeline(transaction=True)
    for field, count in (("events_input_total_rows", input_rows),
                         ("events_filtered_total_rows", filtered),
                         ("events_invalid_total_rows", invalid),
                         ("events_duplicate_total_rows", duplicates),
                         ("events_late_total_rows", late)):
        pipe.hincrby(META_STREAM, field, count)
    pipe.hset(META_STREAM, mapping={"events_input_batch_rows": input_rows,
                                    "events_invalid_batch_rows": invalid,
                                    "events_duplicate_batch_rows": duplicates,
                                    "events_late_batch_rows": late})
    if kafka_offsets:
        pipe.hset(META_KAFKA_OFFSETS, mapping=kafka_offsets)
    pipe.set(key, batch_id)
    pipe.delete(batch_rows_key(query_id, batch_id))
    pipe.execute()


class ProgressListener(StreamingQueryListener):
    def __init__(self, r):
        super().__init__()
        self.r = r

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        try:
            record_progress(self.r, json.loads(event.progress.json))
        except Exception:
            log.exception("could not record Spark progress")

    def onQueryTerminated(self, event):
        pass
