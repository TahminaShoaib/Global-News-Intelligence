# GDELT Spark Silver

The Windows task **GDELT Spark Silver** starts at sign-in after a one-minute delay. The laptop must be awake and signed in. Spark runs two local queries every 45 seconds, with a cap of 5,000 Kafka records per query per trigger. Each uses its own checkpoint and output directory. The historical dashboard is unchanged.

## Check operations

Run in PowerShell 7.

```powershell
Set-Location D:\BigDataPlatform\projects\Global_News_Intelligence
Get-ScheduledTask -TaskName 'GDELT*' | Select-Object TaskName,State
Get-Content checkpoints/silver/live.json
Get-Content checkpoints/silver/live/last_batch.json
Get-Content checkpoints/silver/replay/last_batch.json
Get-Content logs/silver-stream.log -Tail 15
.venv/Scripts/python.exe tests/verify_silver.py
```

Check both the heartbeat time and active flag. An idle stream can have an old last batch while its heartbeat advances. The verification script compares distinct event IDs with original archives. Run it after ingestion and publishing have caught up. Live verification covers all collected files. Replay verification covers files represented in Silver.

## Output contract

| Mode | Kafka topic | Parquet root |
|---|---|---|
| Live | gdelt.events.raw | data/streaming/live/silver |
| Replay | gdelt.events.replay | data/streaming/replay/silver |
| Synthetic test | gdelt.stream.validation.v1 | data/streaming/test/silver |

Each Parquet partition uses the UTC DATEADDED day. GLOBALEVENTID is a string. Each accepted row includes its source interval, Kafka coordinates, run and replay flag. Invalid records go to the corresponding quarantine directory with payload and rejection reason. Unknown geography is allowed.

Spark decodes the 69-field contract, casts columns, validates records and declares a two-hour watermark. The local Python micro-batch sink uses the previous maximum event time minus two hours to expire its SQLite active-ID index. A persistent accepted-ID index catches older duplicates. Late unique events are kept with late_arrival=true. Future Gold processing must refresh affected hours. Repeated replay runs share one deduplication scope.

The sink atomically replaces each deterministic Parquet part, then commits the batch manifest and IDs together in SQLite. Downstream jobs should consume files listed in committed reports from the batches table in checkpoints/silver/<mode>/sink.sqlite. Cross-file atomic publication is not guaranteed to direct directory scans. This bounded local sink collects each micro-batch on the driver and requires disk space for its growing durable ID index.

## Recovery

Keep Kafka offsets, Spark checkpoints, the SQLite sink and Parquet together. Never delete a checkpoint to force a retry. Kafka data loss stops the query. If retention expired, reconcile with Bronze before continuing. The Windows task retries failed starts five times at two-minute intervals. For a stopped task, inspect logs and run Start-ScheduledTask 'GDELT Spark Silver' after resolving the cause.

The project uses JDK 17 and Spark 4.0.4 with the cached Scala 2.13 Kafka connector, token provider, Kafka client and Commons Pool jars under cache/ivy/jars. On a fresh copy restore the matching jars, run ./src/streaming/build_stream.ps1 and then ./Register-Silver.ps1. The local Java adapter uses Windows directory permissions for Spark checkpoint files. Run tests/stream_check.py with the activated project environment for a separate synthetic restart test.
