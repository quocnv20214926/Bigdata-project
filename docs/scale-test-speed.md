# Speed-Layer Scale Test

Until week 10 the speed layer had processed at most 200,000 events (the October
sample). This test pushes 4 million real events (October 1, 00:00 → October 4,
08:38, 3.2 days) through the production streaming job and records throughput,
micro-batch time and Redis memory over time; a second series varies the
micro-batch size and the number of shuffle partitions on the first million events.

## 1. Setup and method

| | |
|---|---|
| Data | first 4,000,000 rows of `data/raw/2019-Oct.csv` (3,997,940 after dropping exact duplicates) |
| Job | `streaming/main.py` as in `master` (3-phase `foreachBatch`, fail-stop guard, bounded co-occurrence), Spark 3.5 `local[*]` |
| Machine | 2 cores, 7 GB RAM; Spark, Redis and the sampler on the same machine |
| Source | **file source** (`STREAM_SOURCE=file`): the events as JSON lines, one file per micro-batch (`maxFilesPerTrigger=1`), all present at start, i.e. the equivalent of `replayer --speed 0` with `MAX_OFFSETS_PER_TRIGGER` = rows per file. Kafka was not available on the test machine, so consumer lag is not recorded here |
| Redis | 8, no `maxmemory` limit (to see the real footprint; Docker uses 2 GB, `volatile-lru`) |
| Sampling | `streaming/benchmark/sampler.py` every 5 s: `rt:meta:stream`, Redis `INFO`, keys per prefix every minute; summary and charts by `streaming/benchmark/report.py` |

Reproduce on the Docker stack (Kafka source, consumer lag recorded):

```powershell
.\scripts\scale-test.ps1 -LoadTopic -Events 4000000                      # load the topic once, run 50k x 6
.\scripts\scale-test.ps1 -Configs "10000x6","50000x6","200000x6","50000x2"   # reuse the loaded topic
.\scripts\scale-test.ps1 -LoadTopic -Events 0                            # the whole month (see section 4 first)
```

Results: `docs/scale/<run>.csv` (samples), `.json` (summary), `.png` (charts), `compare.md`.

## 2. Four million events

![4M events](scale/local-4m-file.png)

| Measure | Result |
|---|---|
| Events processed | 3,997,940 in 24 min 53 s (80 micro-batches of 50,000) |
| Throughput | **2,678 events/s** on average; 3,000–4,100 /s in the first 5 minutes, 2,300–2,500 /s at the end |
| Micro-batch duration | p50 19.2 s, p95 25.6 s, max 28.4 s; it grows from 13 s to about 20 s as Redis fills (the peak at minutes 8–10 is another Spark job run on the same machine) |
| Event time covered | 77.1 h of data in 24.9 min: **186 × real time** |
| Redis memory | **1,377 MB** at the end, 361 bytes per event, 2.87 M keys, 0 evictions |
| Recovery guard | never blocked (`events_recovery_blocked = 0`) |

Redis memory as the replay advances:

| Events | Event time reached | Redis | Keys | Added per million events |
|---:|---|---:|---:|---:|
| 1.05 M | Oct 1, 17:28 | 467 MB | 0.96 M | 467 MB |
| 2.05 M | Oct 2, 14:57 | 803 MB | 1.68 M | 336 MB |
| 3.05 M | Oct 3, 13:08 | 1,123 MB | 2.33 M | 320 MB |
| 4.00 M | Oct 4, 08:38 | 1,377 MB | 2.87 M | 254 MB |

Keys at the end, by family:

| Family | Keys | Grows with | Bounded by |
|---|---:|---|---|
| `rt:sess:*` (session windows) | 866,537 | sessions | TTL 2 h (wall clock) |
| `user:recent:*` | 512,972 | users | TTL 24 h (wall clock) |
| `rec:rt:*` (+ `rt:rect:*`) | 505,803 | users | TTL 6 h (wall clock) |
| `rt:cooc:pair:*` | 236,865 | products × days | 7-day event-time horizon, TTL 8 days |
| `rt:prod:*` | 99,119 | products | TTL 30 days |
| `sim:cooc:*` | 95,932 | products | TTL 7 days |
| `user:bought:*` | 43,297 | buyers | TTL 30 days |
| `rt:trend:*`, `trend:cat:*` | 6,657 | categories × windows | event-time window eviction |

## 3. Micro-batch size and shuffle partitions (first million events)

Same job, the first million events (October 1, 00:00–17:00), one run per configuration from an empty Redis and checkpoint. Results: `docs/scale/local-1m-*.json`, `docs/scale/compare-local-1m.md`.

| Events per micro-batch | Shuffle partitions | Events | Time | **Events/s** | Micro-batch p50 / p95 | Redis at the end |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 6 | 979,471 | 9 min 16 s | **1,762** | 5.3 s / 6.7 s | 434 MB |
| 50,000 | 6 | 999,498 | 4 min 49 s | **3,458** | 14.3 s / 16.2 s | 444 MB |
| 200,000 | 6 | 999,498 | 3 min 20 s | **4,998** | 50.1 s / 50.5 s | 447 MB |
| 50,000 | 2 | 999,498 | 5 min 15 s | **3,173** | 16.4 s / 20.0 s | 444 MB |
| 50,000 | 12 | 999,498 | 6 min 02 s | **2,761** | 18.8 s / 20.5 s | 444 MB |

The 10,000-event run stopped at 979,471 events: the sampler ended it after 60 s without progress before the last files were read; its rate is unaffected.

## 4. What the numbers say

**Micro-batch size is a latency / throughput trade-off with a fixed cost per batch.** The
three sizes fit almost exactly `time per micro-batch ≈ 2.7 s + 0.24 ms × events`
(10k → 5.3 s, 50k → 14.3 s, 200k → 50.1 s). The 2.7 s is paid whatever the size: several
Spark jobs per micro-batch (the three phases and their shuffles, trending, the
statistics action), each with its scheduling and Python worker start-up, plus the
Redis transactions of the guard. Small batches keep the
event-to-Redis delay low (the demo's 2–3 s with a handful of events) but cap the
throughput at 1,760 events/s; 200,000-event batches reach 5,000 /s, at 50 s per batch.
The default `MAX_OFFSETS_PER_TRIGGER=50000` is a middle point (3,460 /s, 14 s) used only
while catching up: live traffic arrives in batches of a few hundred events.

**Shuffle partitions should match the cores.** On 2 cores, 6 partitions (3,458 /s) beat
2 (3,173 /s: phases cannot overlap Python work with Redis waits) and 12 (2,761 /s: more
tasks than cores, each paying Python worker and Redis connection overhead). On a
cluster the right value is a small multiple of the total cores, and the Kafka source's
6 partitions cap the parallelism of the first stage.

**The work per event grows with the state.** In the 4 M run the same 50,000-event batch
takes 13 s at the start and about 20 s after 3 M events: larger `rec:rt` lists to decay
and rewrite, larger co-occurrence hashes to refresh, and a Redis with 2–3 M keys. The
growth is moderate (×1.5 for ×4 the data); it is the reason to bound per-user state by
event time as well (section 5).

**Memory is what breaks first, not throughput.** Every family that grows with users
or sessions (`rt:sess`, `user:recent`, `rec:rt`: 1.9 M of the 2.9 M keys) is bounded
only by a TTL counted in **wall-clock** time. A replay at 186 × real time compresses
3.2 days of users into 25 minutes, so nothing expires. The co-occurrence state, bounded
by **event** time (ADR 006), stays small. Memory still grows by 250–470 MB per million
events (sub-linear: returning users reuse their keys).

- **In the Docker stack** (`maxmemory 2gb`, `volatile-lru`) a fast replay reaches the
  limit after roughly 6.5–7 M events (about 5.5 days of October). From then on Redis evicts
  speed-layer keys (all have a TTL); the batch keys (no TTL) are safe. Recommendations
  keep working but lose state for the least recently used users. The whole month
  (42 M events) cannot be replayed at full speed with this configuration.
- **At real speed** (live traffic, ×1) the TTLs do expire: the steady state is about one
  day of users for `user:recent`, 6 h for `rec:rt`, 2 h for sessions — a few hundred MB
  for this shop (≈ 190,000 users a day on October 1).
- **Throughput has headroom.** October averages 16 events/s (42.4 M / 31 days); the
  layer processes ~2,700 /s on 2 cores, about 170 × the average rate. A full-month
  replay would take about 4.5 h of processing if memory allowed it.

## 5. Improvements this points to

1. **Event-time TTLs for per-user keys during replays**: expire `user:recent`, `rec:rt`
   and `rt:sess` by the stream clock (as the co-occurrence buckets already do), e.g. a
   periodic sweep of users whose newest event is older than the TTL in event time.
2. **Smaller session state**: `rt:sess:*` is the largest family; a session idle for
   30 min of event time can be dropped.
3. **Cap the replay rate** to what the TTLs can absorb (`--max-rate`), or give Redis
   more memory for full-month experiments.
4. **Profile the phases** of `foreachBatch` (time per phase in `rt:meta:stream`) to
   confirm where the 13 → 20 s growth comes from.

## 6. Limits of this test

- File source instead of Kafka: no consumer lag, no Kafka fetch cost (small at this rate).
- One 2-core machine for Spark, Redis and the sampler; numbers compare configurations,
  they are not cluster numbers.
- Redis without `maxmemory`, to measure the footprint; the Docker run with the 2 GB limit
  (script above) shows the eviction behaviour.
