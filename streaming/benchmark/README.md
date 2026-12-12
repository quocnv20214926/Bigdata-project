# streaming/benchmark/: speed-layer scale test

| File | Purpose |
|---|---|
| `sampler.py` | Polls `rt:meta:stream`, `rt:meta:kafka_offsets`, Kafka end offsets and Redis `INFO` every few seconds during a replay; writes one CSV row per sample; stops when the stream is idle and the lag is 0 |
| `report.py` | Summary (throughput, micro-batch p50 / p95, lag, Redis memory, keys per prefix) as JSON, a 4-panel chart, and a comparison table of several runs |

Docker (Kafka source): `scripts/scale-test.ps1`. Results and analysis:
[docs/scale-test-speed.md](../../docs/scale-test-speed.md).

Without Kafka (file source, as in the document):

```bash
python -m ingestion.replayer --file data/raw/2019-Oct.csv --dry-run --speed 0 --limit 4000000 \
  | split -l 50000 -d -a 3 --additional-suffix=.json - /tmp/stream_in/part-
STREAM_SOURCE=file INPUT_DIR=/tmp/stream_in CHECKPOINT_LOCATION=/tmp/ckpt python streaming/main.py &
python -m streaming.benchmark.sampler --out docs/scale/run.csv --kafka none
python -m streaming.benchmark.report docs/scale/run.csv --label "4M, 50k per batch"
```
