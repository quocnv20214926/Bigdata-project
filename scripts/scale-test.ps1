# Speed-layer scale test on the Docker stack (A1).
#
# 1. (optional, -LoadTopic) empties the Kafka topic and loads -Events events of
#    data/raw/2019-Oct.csv into it once, as fast as possible;
# 2. for every configuration "maxOffsetsPerTrigger x shufflePartitions":
#    stops the streaming job, clears Pair 2's Redis keys and the checkpoint,
#    restarts the job (it reads the topic from the beginning), samples progress,
#    lag and Redis memory until the topic is fully processed, then summarises it.
# Pair 1's keys (rec:batch, sim:item, pop:*) are kept.
#
# Usage (repository root, venv active, stack up with `dc up -d --build`):
#   .\scripts\scale-test.ps1 -LoadTopic -Events 4000000
#   .\scripts\scale-test.ps1 -LoadTopic -Events 0 -Configs "50000x6"                 # whole month (~42 M)
#   .\scripts\scale-test.ps1 -Configs "10000x6","50000x6","200000x6","50000x2","50000x12"
# Results: docs/scale/<config>.csv / .json / .png and docs/scale/compare.md

param(
    [string[]]$Configs = @("50000x6"),
    [switch]$LoadTopic,
    [int]$Events = 4000000,
    [string]$File = "data\raw\2019-Oct.csv",
    [string]$Out = "docs\scale"
)
$ErrorActionPreference = "Stop"
. .\scripts\load-env.ps1 | Out-Null
New-Item -ItemType Directory -Force -Path $Out | Out-Null

if ($LoadTopic) {
    Write-Host "== emptying topic 'events' and loading $Events events"
    dc stop streaming | Out-Null
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic events 2>$null
    Start-Sleep -Seconds 5
    dc up -d kafka-init | Out-Null
    dc wait kafka-init | Out-Null
    $limit = @()
    if ($Events -gt 0) { $limit = @("--limit", "$Events") }
    python -m ingestion.replayer --file $File --speed 0 --progress-every 500000 @limit
}

foreach ($cfg in $Configs) {
    $offsets, $parts = $cfg.Split("x")
    $label = "offsets$offsets-partitions$parts"
    Write-Host "== ${label}: reset speed layer and checkpoint"
    dc stop streaming | Out-Null
    dc rm -f streaming | Out-Null
    python -m streaming.reset_speed --execute --confirm REBUILD_SPEED_ONLY | Out-Null
    docker volume rm recsys_stream-checkpoints 2>$null | Out-Null
    docker exec redis redis-cli CONFIG RESETSTAT | Out-Null       # evicted_keys from 0

    $env:MAX_OFFSETS_PER_TRIGGER = $offsets
    $env:SHUFFLE_PARTITIONS = $parts
    $env:STARTING_OFFSETS = "earliest"
    dc up -d streaming | Out-Null
    Write-Host "== ${label}: sampling until the topic is processed (lag 0, idle 90 s)"
    python -m streaming.benchmark.sampler --out "$Out\$label.csv" --interval 5 --idle 90
    python -m streaming.benchmark.report "$Out\$label.csv" --label $label | Select-Object -Last 3
}
Remove-Item Env:MAX_OFFSETS_PER_TRIGGER, Env:SHUFFLE_PARTITIONS, Env:STARTING_OFFSETS -ErrorAction SilentlyContinue

python -m streaming.benchmark.report (Get-ChildItem "$Out\offsets*.csv" | ForEach-Object FullName) --compare "$Out\compare.md" --no-plot
Write-Host "== done: $Out\compare.md"
