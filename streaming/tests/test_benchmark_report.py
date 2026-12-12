"""Scale-test summary on synthetic samples (no Spark, no Redis)."""

from __future__ import annotations

import csv

from streaming.benchmark import report
from streaming.benchmark.sampler import FIELDS


def write_samples(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in FIELDS})


def test_summary_from_samples(tmp_path):
    rows = []
    for i in range(40):                       # 1,000 events every 10 s, then idle
        total = min(i, 30) * 1000
        rows.append({"t": 1_000 + 10 * i, "elapsed_s": 10 * i, "events_total": total, "batch_ms": 4000,
                     "batch_rows": 1000, "stream_clock": 1_569_888_000 + 60 * min(i, 30),
                     "redis_used_bytes": 1_000_000 + total * 100, "redis_keys": total // 2,
                     "redis_evicted_keys": 0, "lag": max(0, 30_000 - total), "recovery_blocked": 0})
    path = tmp_path / "run.csv"
    write_samples(path, rows)
    s = report.summarise(report.load(str(path)), "synthetic")
    assert s["events"] == 30_000
    assert s["active_seconds"] == 300
    assert s["throughput_avg_eps"] == 100.0
    assert s["throughput_p50_eps"] == 100.0          # 60 s windows smooth the 10 s steps
    assert s["batch_ms_p50"] == 4000
    assert s["lag_max"] == 30_000 and s["lag_final"] == 0
    assert s["event_time_speedup"] == 6.0             # 1,800 s of event time in 300 s
    assert "| synthetic | 30,000 |" in report.compare_table([s])


def test_no_progress_is_reported(tmp_path):
    path = tmp_path / "idle.csv"
    write_samples(path, [{"t": 1, "events_total": 0}, {"t": 6, "events_total": 0}])
    s = report.summarise(report.load(str(path)), "idle")
    assert s["note"] == "no progress recorded"
