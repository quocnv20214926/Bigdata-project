"""Storage layout benchmark (A3): raw CSV vs Parquet, compression, partitioning, file sizes.

The same cleaned events (batch.etl: read_raw -> annotate -> clean) are written in
several layouts, then the same six queries run on each:

  Q1 count            SELECT count(*)                                   (metadata vs full scan)
  Q2 one day          one event_date, count by event_type                (partition pruning)
  Q3 two columns      avg(price) by event_type over all rows             (column pruning)
  Q4 one user         all events of one user_id                          (row-group skipping, min/max stats)
  Q5 full scan        every column of every row, written to Spark's "noop" sink
  Q6 one day, all     every column of one event_date, to "noop"              (partition pruning)

For every layout: bytes on disk, number of files, write time; for every query: median
wall time of --repeat runs and the bytes Spark actually read (Spark UI REST API,
stage inputBytes). Everything runs on one machine with a warm OS cache, so the
numbers compare layouts with each other, not with a cluster.

    python -m benchmarks.storage.storage_bench --input data/raw/2019-Oct.csv \
        --work /tmp/storage --json docs/storage-benchmark.json
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import sys
import time
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch.etl import annotate, clean, read_raw

LAYOUTS = {
    # name: (format, options, partition columns, rows per file / repartition rule, description)
    "csv": ("csv", {"header": "true"}, [], None, "CSV, uncompressed (as downloaded)"),
    "csv_gzip": ("csv", {"header": "true", "compression": "gzip"}, [], None, "CSV, gzip"),
    "parquet_snappy": ("parquet", {"compression": "snappy"}, [], None, "Parquet, snappy, no partitions"),
    "parquet_zstd": ("parquet", {"compression": "zstd"}, [], None, "Parquet, zstd, no partitions"),
    "parquet_zstd_shuffled": ("parquet", {"compression": "zstd"}, [], "shuffled",
                              "Parquet, zstd, no partitions, rows in random order (no clustering by date)"),
    "parquet_zstd_date": ("parquet", {"compression": "zstd"}, ["event_date"], "date",
                          "Parquet, zstd, partitioned by event_date, one file per day (the project's layout)"),
    "parquet_zstd_date_sorted": ("parquet", {"compression": "zstd"}, ["event_date"], "date_sorted",
                                 "same, rows sorted by user_id inside each day"),
    "parquet_zstd_small_files": ("parquet", {"compression": "zstd"}, ["event_date"], "small",
                                 "same partitions, 200 small files per day (anti-pattern)"),
}


def dir_stats(path: str) -> tuple[int, int]:
    total, files = 0, 0
    for root, _, names in os.walk(path):
        for n in names:
            if n.startswith(("_", ".")) or n.endswith(".crc"):
                continue
            total += os.path.getsize(os.path.join(root, n))
            files += 1
    return total, files


class InputBytes:
    """Bytes read by the stages of one job group, from the Spark UI REST API."""

    def __init__(self, spark: SparkSession):
        self.sc = spark.sparkContext
        self.base = f"{self.sc.uiWebUrl}/api/v1/applications/{self.sc.applicationId}"

    def _get(self, path: str):
        with urllib.request.urlopen(self.base + path, timeout=10) as r:
            return json.loads(r.read())

    def of_group(self, group: str) -> int | None:
        try:
            jobs = [j for j in self._get("/jobs") if j.get("jobGroup") == group]
            stage_ids = {s for j in jobs for s in j.get("stageIds", [])}
            total = 0
            for sid in stage_ids:
                for attempt in self._get(f"/stages/{sid}"):
                    total += attempt.get("inputBytes", 0)
            return total
        except Exception:
            return None


def write_layout(df, name: str, path: str) -> float:
    fmt, opts, parts, rule, _ = LAYOUTS[name]
    out = df
    if rule == "date":
        out = df.repartition("event_date")
    elif rule == "date_sorted":
        out = df.repartition("event_date").sortWithinPartitions("event_date", "user_id")
    elif rule == "shuffled":
        out = df.repartition(5)            # round-robin: every file holds every day
    elif rule == "small":
        out = df.repartition(200, "event_date", "user_session")
    elif fmt == "csv":
        out = df.drop("event_date").coalesce(1)          # one file, like the downloaded CSV
    else:
        out = df          # unpartitioned Parquet keeps event_date as an ordinary column
    started = time.time()
    w = out.write.mode("overwrite").options(**opts)
    if parts:
        w = w.partitionBy(*parts)
    getattr(w, fmt)(path)
    return time.time() - started


def read_layout(spark, name: str, path: str, schema):
    fmt = LAYOUTS[name][0]
    if fmt == "csv":
        df = spark.read.csv(path, header=True, schema=schema)
        return df.withColumn("event_date", F.to_date("event_time"))
    return spark.read.parquet(path)


def queries(df, day: str, user: int):
    return {
        "q1_count": lambda: df.count(),
        "q2_one_day": lambda: df.where(F.col("event_date") == F.lit(day)).groupBy("event_type").count().collect(),
        "q3_two_columns": lambda: df.groupBy("event_type").agg(F.avg("price")).collect(),
        "q4_one_user": lambda: df.where(F.col("user_id") == user).collect(),
        "q5_full_scan": lambda: df.write.format("noop").mode("overwrite").save(),
        "q6_one_day_all_columns": lambda: df.where(F.col("event_date") == F.lit(day))
                                            .write.format("noop").mode("overwrite").save(),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", action="append", required=True, help="raw REES46 CSV (.csv or .csv.gz)")
    p.add_argument("--work", default="/tmp/storage", help="scratch folder for the layouts (deleted at the end)")
    p.add_argument("--layouts", nargs="*", default=list(LAYOUTS))
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--driver-memory", default=os.getenv("SPARK_DRIVER_MEMORY", "4g"))
    p.add_argument("--json", default=None)
    p.add_argument("--merge", action="store_true", help="add the layouts to an existing --json file")
    p.add_argument("--keep", action="store_true", help="keep the written layouts")
    a = p.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.master("local[*]").appName("storage-bench")
             .config("spark.driver.memory", a.driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    meter = InputBytes(spark)

    started = time.time()
    events = clean(annotate(read_raw(spark, a.input))).cache()
    rows = events.count()
    days = [r[0] for r in events.select(F.col("event_date").cast("string").alias("d")).distinct().orderBy("d").collect()]
    day = days[len(days) // 2]
    user = events.groupBy("user_id").count().orderBy(F.desc("count")).first()["user_id"]
    schema = events.drop("event_date").schema
    print(f"{rows:,} clean events, {len(days)} days ({days[0]} .. {days[-1]}), query day {day}, user {user}, "
          f"{time.time() - started:.0f} s", flush=True)

    raw_bytes = sum(os.path.getsize(f) for f in a.input)
    result = {"input": a.input, "input_bytes": raw_bytes, "rows": rows, "days": days, "query_day": day,
              "query_user": int(user), "repeat": a.repeat, "cores": os.cpu_count(), "layouts": {}}
    os.makedirs(a.work, exist_ok=True)
    for name in a.layouts:
        path = os.path.join(a.work, name)
        shutil.rmtree(path, ignore_errors=True)
        write_s = write_layout(events, name, path)
        size, files = dir_stats(path)
        df = read_layout(spark, name, path, schema)
        entry = {"description": LAYOUTS[name][4], "bytes": size, "files": files,
                 "write_s": round(write_s, 1), "bytes_per_row": round(size / rows, 1), "queries": {}}
        for q, fn in queries(df, day, user).items():
            times = []
            group = f"{name}:{q}"
            for i in range(a.repeat):
                spark.sparkContext.setJobGroup(f"{group}:{i}", group)
                t0 = time.time()
                fn()
                times.append(time.time() - t0)
            read = meter.of_group(f"{group}:{a.repeat - 1}")
            entry["queries"][q] = {"median_s": round(statistics.median(times), 2),
                                   "runs_s": [round(t, 2) for t in times], "input_bytes": read}
        result["layouts"][name] = entry
        print(f"{name:<26} {size / 2**20:8.1f} MB {files:5d} files  write {write_s:6.1f} s  " +
              "  ".join(f"{q[:2]} {v['median_s']:.2f}s" for q, v in entry["queries"].items()), flush=True)
        if not a.keep:
            shutil.rmtree(path, ignore_errors=True)
    spark.stop()
    if a.json:
        if a.merge and Path(a.json).exists():
            old = json.loads(Path(a.json).read_text())
            if old.get("rows") == result["rows"]:
                old["layouts"].update(result["layouts"])
                result = old
        Path(a.json).write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
