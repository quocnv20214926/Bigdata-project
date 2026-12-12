# benchmarks/: measurements shared by both pairs

| Folder | What | Report |
|---|---|---|
| `storage/` | Layout of the clean events: CSV, CSV gzip, Parquet snappy / zstd, partitioned by `event_date`, sorted, small files; size, write time, time and bytes read of six queries | [docs/storage-benchmark.md](../docs/storage-benchmark.md) |

The speed-layer scale test lives with the streaming code (`streaming/benchmark/`,
report in [docs/scale-test-speed.md](../docs/scale-test-speed.md)).

```bash
# Needs PySpark + Java 17 (or run it inside the airflow container, which has both)
SPARK_DRIVER_MEMORY=4g python -m benchmarks.storage.storage_bench \
    --input data/raw/2019-Oct.csv --work /tmp/storage --json docs/storage-benchmark.json
```

`--input` takes `.csv` or `.csv.gz` and can be repeated; use a slice (e.g. the first
4 M rows, `head -n 4000001`) on a laptop. `--layouts` runs only some layouts,
`--keep` keeps the written folders to inspect them.
