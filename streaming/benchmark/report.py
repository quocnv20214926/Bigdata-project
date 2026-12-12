"""Summarise scale-test samples (streaming/benchmark/sampler.py) into numbers and charts.

    python -m streaming.benchmark.report docs/scale/run1.csv --label "50k, 6 partitions"
    python -m streaming.benchmark.report docs/scale/*.csv --compare docs/scale/compare.md

One file: prints a summary, writes <csv>.json and <csv>.png (throughput, lag,
micro-batch duration, Redis memory over time). Several files with --compare:
one Markdown table, one row per run.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from pathlib import Path


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def load(path: str) -> list[dict]:
    with open(path, newline="") as f:
        return [{k: num(v) if k != "t" else int(v) for k, v in row.items()} for row in csv.DictReader(f)]


def pct(values, q):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    return values[min(len(values) - 1, int(round(q * (len(values) - 1))))]


def window_rates(rows, total, first, last, window=60):
    """Events/s over sliding windows of >= `window` seconds (micro-batches are longer than a sample)."""
    rates, j = [], first
    for i in range(first, last + 1):
        while j <= last and rows[j]["t"] - rows[i]["t"] < window:
            j += 1
        if j > last:
            break
        rates.append((total[j] - total[i]) / (rows[j]["t"] - rows[i]["t"]))
    return rates or [0.0]


def summarise(rows: list[dict], label: str = "") -> dict:
    total = [r["events_total"] or 0 for r in rows]
    active = [i for i in range(1, len(rows)) if total[i] > total[i - 1]]
    if not active:
        return {"label": label, "events": int(total[-1]) if total else 0, "note": "no progress recorded"}
    first, last = active[0] - 1, active[-1]
    seconds = rows[last]["t"] - rows[first]["t"]
    events = total[last] - total[first]
    rates = window_rates(rows, total, first, last)
    batch_ms = [r["batch_ms"] for r in rows[first:last + 1]]
    batch_rows = [r["batch_rows"] for r in rows[first:last + 1]]
    clock = [r["stream_clock"] for r in rows[first:last + 1] if r["stream_clock"]]
    lags = [r["lag"] for r in rows if r["lag"] is not None]
    mem = [r["redis_used_bytes"] for r in rows if r["redis_used_bytes"]]
    final = rows[-1]
    keys = {k[5:]: int(v) for k, v in final.items() if k.startswith("keys_") and v is not None}
    return {
        "label": label,
        "events": int(events),
        "active_seconds": int(seconds),
        "throughput_avg_eps": round(events / seconds, 1) if seconds else None,
        "throughput_p50_eps": round(pct(rates, 0.5), 1),
        "throughput_p90_eps": round(pct(rates, 0.9), 1),
        "batch_ms_p50": pct(batch_ms, 0.5), "batch_ms_p95": pct(batch_ms, 0.95), "batch_ms_max": pct(batch_ms, 1.0),
        "batch_rows_p50": pct(batch_rows, 0.5),
        "kafka_to_redis_p95_ms_p50": pct([r["kafka_to_redis_p95_ms"] for r in rows], 0.5),
        "lag_max": int(max(lags)) if lags else None,
        "lag_final": int(lags[-1]) if lags else None,
        "event_time_covered_h": round((clock[-1] - clock[0]) / 3600, 1) if len(clock) > 1 else None,
        "event_time_speedup": round((clock[-1] - clock[0]) / seconds, 1) if len(clock) > 1 and seconds else None,
        "redis_mb_final": round(mem[-1] / 2**20, 1) if mem else None,
        "redis_mb_max": round(max(mem) / 2**20, 1) if mem else None,
        "redis_bytes_per_event": round(mem[-1] / total[last]) if mem and total[last] else None,
        "redis_keys_final": int(final["redis_keys"] or 0),
        "redis_evicted_keys": int(final.get("redis_evicted_keys") or 0),
        "keys_by_prefix_final": keys,
        "recovery_blocked": bool(final["recovery_blocked"]),
    }


def plot(rows: list[dict], out: str, title: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    t0 = rows[0]["t"]
    x = [(r["t"] - t0) / 60 for r in rows]
    tot = [r["events_total"] or 0 for r in rows]
    rate = []
    for i in range(len(rows)):                      # events/s over the previous 60 s
        j = i
        while j > 0 and rows[i]["t"] - rows[j]["t"] < 60:
            j -= 1
        rate.append((tot[i] - tot[j]) / max(1, rows[i]["t"] - rows[j]["t"]))
    fig, ax = plt.subplots(2, 2, figsize=(11, 6.5), sharex=True)
    panels = [
        (ax[0][0], rate, "events processed per second (60 s window)"),
        (ax[0][1], [r["lag"] for r in rows], "Kafka consumer lag (messages)"),
        (ax[1][0], [(r["batch_ms"] or 0) / 1000 for r in rows], "last micro-batch duration (s)"),
        (ax[1][1], [(r["redis_used_bytes"] or 0) / 2**20 for r in rows], "Redis memory (MB)"),
    ]
    for a, y, name in panels:
        ys = [v if v is not None else float("nan") for v in y]
        if all(v is None for v in y):
            a.text(0.5, 0.5, "not recorded (no Kafka: file source)", ha="center", va="center",
                   transform=a.transAxes, color="#777")
        else:
            a.plot(x, ys, linewidth=1.2, color="#2a6fdb")
        a.set_title(name, fontsize=10)
        a.grid(alpha=0.3)
    for a in ax[1]:
        a.set_xlabel("minutes since start")
    fig.suptitle(title, fontsize=11)
    fig.tight_layout()
    fig.savefig(out, dpi=110)
    plt.close(fig)


def compare_table(summaries: list[dict]) -> str:
    head = ("| Run | Events | Active time | Avg events/s | p50 events/s | Micro-batch p50 / p95 | "
            "Max lag | Redis MB | Bytes/event |")
    lines = [head, "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for s in summaries:
        if "note" in s:
            lines.append(f"| {s['label']} | {s['events']:,} | {s['note']} |||||||")
            continue
        lines.append(
            f"| {s['label']} | {s['events']:,} | {s['active_seconds'] // 60} min {s['active_seconds'] % 60} s | "
            f"{s['throughput_avg_eps']:,} | {s['throughput_p50_eps']:,} | "
            f"{(s['batch_ms_p50'] or 0) / 1000:.1f} s / {(s['batch_ms_p95'] or 0) / 1000:.1f} s | "
            f"{'-' if s['lag_max'] is None else format(s['lag_max'], ',')} | {s['redis_mb_final']} | "
            f"{s['redis_bytes_per_event']} |")
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("csv", nargs="+")
    p.add_argument("--label", default=None, help="label of a single run (default: file name)")
    p.add_argument("--compare", default=None, help="write a Markdown comparison of all runs here")
    p.add_argument("--no-plot", action="store_true")
    a = p.parse_args()
    summaries = []
    for path in a.csv:
        rows = load(path)
        label = a.label if a.label and len(a.csv) == 1 else Path(path).stem
        s = summarise(rows, label)
        summaries.append(s)
        Path(path).with_suffix(".json").write_text(json.dumps(s, indent=2) + "\n")
        if not a.no_plot and rows:
            plot(rows, str(Path(path).with_suffix(".png")), label)
        if len(a.csv) == 1:
            print(json.dumps(s, indent=2))
    table = compare_table(summaries)
    print(table)
    if a.compare:
        Path(a.compare).write_text(table + "\n")


if __name__ == "__main__":
    main()
