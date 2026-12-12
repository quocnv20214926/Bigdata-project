# Storage Layout Benchmark

How the layout of the clean events affects size, write time, and the time and bytes
read by typical queries. Script: `benchmarks/storage/storage_bench.py`; raw results:
`docs/storage-benchmark.json`.

## 1. Setup

| | |
|---|---|
| Data | first 4,000,000 rows of `data/raw/2019-Oct.csv` → 3,997,940 clean events (`batch.etl`: `read_raw` → `annotate` → `clean`), October 1–4 |
| Engine | Spark 3.5, `local[*]`, 2 cores, driver 4 GB, local disk, warm OS cache |
| Queries | Q1 `count(*)` · Q2 one day, count by event type · Q3 `avg(price)` by event type (2 columns, all rows) · Q4 all events of one user (the most active one) · Q5 every column of every row · Q6 every column of one day (October 3) |
| Measures | size and file count on disk, write time, median of 3 runs per query, **bytes read** (Spark UI REST API, stage `inputBytes`) |

The same machine and cache for every layout: compare the layouts with each other;
absolute times on a cluster reading from MinIO / S3 would be larger, and the bytes
read would matter more (they cross the network).

## 2. Size and write time

| Layout | Size | vs CSV | Files | Bytes per row | Write |
|---|---:|---:|---:|---:|---:|
| CSV, uncompressed (as downloaded) | 513.2 MB | 100 % | 1 | 134.6 | 6.9 s |
| CSV, gzip | 148.2 MB | 29 % | 1 | 38.9 | 12.6 s |
| Parquet, snappy (Spark's default, **the project's current ETL**) | 128.9 MB | 25 % | 5 | 33.8 | 5.6 s |
| Parquet, zstd | 65.7 MB | 13 % | 5 | 17.2 | 4.4 s |
| Parquet, zstd, partitioned by `event_date` | 65.7 MB | 13 % | 4 | 17.2 | 4.9 s |
| same, sorted by `user_id` inside each day | **53.0 MB** | **10 %** | 4 | 13.9 | 7.8 s |
| same partitions, 200 small files per day | 88.3 MB | 17 % | 800 | 23.2 | 16.8 s |
| Parquet, zstd, rows in random order | 131.9 MB | 26 % | 5 | 34.6 | 11.6 s |

## 3. Queries

Median time (s):

| Layout | Q1 count | Q2 one day, 2 cols | Q3 2 cols, all rows | Q4 one user | Q5 full scan | Q6 one day, all cols |
|---|---:|---:|---:|---:|---:|---:|
| CSV | 0.89 | 4.30 | 2.02 | 4.24 | 4.80 | 4.03 |
| CSV gzip | 2.16 | 7.56 | 4.62 | 8.52 | 10.94 | 8.44 |
| Parquet snappy | 0.09 | 0.24 | 0.39 | 0.69 | 1.11 | 0.44 |
| Parquet zstd | 0.10 | 0.16 | 0.28 | 0.53 | 0.92 | 0.42 |
| zstd, by date | 0.08 | 0.15 | 0.35 | 0.53 | 0.98 | 0.41 |
| zstd, by date, sorted by user | 0.08 | **0.11** | **0.25** | **0.13** | 1.08 | 0.46 |
| zstd, by date, small files | 0.65 | 0.28 | 0.97 | 1.24 | 1.39 | 0.50 |
| zstd, random order | 0.13 | 0.27 | 0.41 | 0.87 | 1.46 | 0.55 |

Bytes read (MB):

| Layout | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 |
|---|---:|---:|---:|---:|---:|---:|
| CSV | 517.5 | 517.5 | 517.5 | 517.5 | 517.5 | 517.5 |
| CSV gzip | 149.4 | 149.4 | 149.4 | 149.4 | 149.4 | 149.4 |
| Parquet snappy | 0.0 | 0.2 | 7.7 | 130.4 | 129.9 | 36.3 |
| Parquet zstd | 0.0 | 0.2 | 7.4 | 66.7 | 66.3 | 18.6 |
| zstd, by date | 0.0 | 0.2 | 7.4 | 66.7 | 66.3 | 18.6 |
| zstd, by date, sorted by user | 0.0 | 0.1 | 7.1 | **7.6** | 53.5 | 14.9 |
| zstd, by date, small files | 3.4 | 13.4 | 48.6 | 94.0 | 91.6 | 25.5 |
| zstd, random order | 0.1 | 0.6 | 7.6 | 133.1 | 133.0 | **55.2** |

## 4. Findings

1. **CSV reads everything, every time.** Whatever the query, CSV reads the whole
   517 MB and parses every field. Gzip makes it 3.5 × smaller but twice as slow: a gzip
   file cannot be split, so one task reads it alone (Q5 10.9 s vs 4.8 s).
2. **Column pruning is the biggest win.** Q3 needs two columns: Parquet reads 7.4 MB of
   66 MB (11 %) against 517 MB for CSV, 7 × faster. Q1 reads nothing at all: the row
   count is in the Parquet footer.
3. **Compression depends on the codec and on the order of the rows.** zstd halves
   snappy (65.7 vs 128.9 MB) on the same rows. The same zstd file with the rows in random
   order is twice as large (131.9 MB): Parquet's dictionary and run-length encodings work
   on neighbouring values, and clustered rows (same day, same user, same session) repeat.
   Sorting by `user_id` inside each day shrinks it further to 53.0 MB.
4. **Pruning by date works with partitions, or by luck.** Q6 (one day of four, all
   columns) reads 18.6 MB from the partitioned layout, a quarter of the data. The
   unpartitioned file reads the same 18.6 MB **only because the rows happen to be in
   date order**: Parquet's min/max statistics let Spark skip the row groups of other
   days. With the rows in random order the statistics cover every day and Spark reads
   55.2 MB, three times more. Partitioning by `event_date` guarantees the pruning
   whatever the order in which data arrives, and makes a re-run of one day replace one
   folder (`batch/etl.py`).
5. **Sorting inside a partition makes point lookups cheap.** All events of one user
   (Q4): 7.6 MB read instead of 66.7 MB, 0.13 s instead of 0.53 s, because each row group
   covers a narrow range of `user_id`. It costs a sort at write time (7.8 s vs 4.9 s).
6. **Small files cost on every query.** 200 files per day instead of one: 34 % larger
   (each file repeats its metadata and compresses less), 3.4 × slower to write, and
   slower to read (Q1 0.65 s vs 0.08 s, Q3 0.97 s vs 0.35 s) because every file means a
   task, a footer to read and an open/close; on S3 / MinIO each one is also an HTTP
   request. The ETL avoids it by writing one file per day.

## 5. What to change in the project

| Change | Where | Expected effect (this benchmark) |
|---|---|---|
| Write the clean Parquet with **zstd** instead of the default snappy | `batch/etl.py` (`.option("compression", "zstd")`) | half the size, slightly faster scans |
| **Sort by `user_id` inside each day** before writing | `batch/etl.py` (`sortWithinPartitions("user_id")`) | another −19 % size, 4 × faster per-user reads; ALS and interaction building group by user |
| Keep **one file per day**, partitioned by `event_date` | already the case | avoids the small-files cost; guarantees date pruning |
| Consider a **table format** (Delta Lake or Iceberg) on MinIO | `batch/etl.py`, `batch/split.py` | atomic replacement of a day (no half-written day for a reader), time travel to the data of a past nightly run, compaction of small files |

These are Pair 1 decisions (ADR 007); the numbers above are the evidence for them.

## 6. Reproduce

```bash
# 4 M rows of October (about 550 MB uncompressed)
head -n 4000001 data/raw/2019-Oct.csv > data/sample/oct_4m.csv
SPARK_DRIVER_MEMORY=4g python -m benchmarks.storage.storage_bench \
    --input data/sample/oct_4m.csv --work /tmp/storage --json docs/storage-benchmark.json
```

Takes about 15 minutes on 2 cores (mostly the CSV and gzip layouts).
