# Global News Intelligence

Run PowerShell 7 from the project root. Use the new live broker only. The legacy start_kafka.ps1 uses the same port and a different cluster.

## Existing installation

Windows Task Scheduler runs GDELT Local Kafka at sign-in. GDELT Events Collector and GDELT Kafka Publisher run every minute while signed in. Keep the machine awake and online. Check timestamps as well as state.

```powershell
Get-ScheduledTask -TaskName 'GDELT*' | Select-Object TaskName, State
Get-Content checkpoints/gdelt_events/status.json, checkpoints/gdelt_events/publisher.json
Get-Content logs/server.log -Tail 10
```

When Kafka is unavailable the collector continues saving Bronze archives. Check the broker log for Windows file locks, ensure the local port is free and restart the task with Start-ScheduledTask 'GDELT Local Kafka'. Never reformat existing storage. Retention is 24 hours or 256 MiB per partition subject to segment rotation. Verify disk usage and broker health over a full day. Kafka retention is independent of Bronze storage.

## Wire contract and recovery

Each UTF-8 JSON record uses a string GLOBALEVENTID key. See config/kafka_events_v1.json. All 61 original fields are strings. DATEADDED is source reporting time. file_id is the 14-digit UTC interval, source_row is one-based, ingested_at is archive verification time and published_at is send preparation time. Both pipeline timestamps are UTC ISO strings.

Live messages go to gdelt.events.raw. Historical test runs go to gdelt.events.replay. Each topic has two partitions and one replica. The download ledger is ledger.sqlite. The publication ledger publication.sqlite records partition offsets only after all message acknowledgements. Crash recovery is at least once. Deduplicate by event ID downstream because a crash between a broker acknowledgement and local commit can cause a resend. Topic deletion or retention expiry requires explicit restoration from Bronze. Acknowledged does not mean still retained or consumed.

```powershell
.venv/Scripts/python.exe tests/test_live_events.py
.venv/Scripts/python.exe src/ingestion/publish_events.py --replay 20261208000000 --run-id audit01
.venv/Scripts/python.exe tests/check_delivery.py
```

The readback test expects a live file and audit01 within broker retention. Reusing the same run ID skips acknowledged intervals. Use a fresh ID for an intentional new replay.

## Fresh Windows installation

Use Python 3.12, Java 17, Kafka 2.13-4.1.2 and PowerShell 7. Update config/java_home.txt, kafka_home.txt, kafka_config.txt and the absolute log.dirs in config/live-server.properties to the new project’s data/kafka_live path. The fresh restore requires internet and several GB free.

```powershell
py -3.12 -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements-lock.txt
. ./activate_project.ps1
python src/ingestion/restore_history.py historical_download_2026-11-09_2026-12-08
python src/ingestion/restore_history.py backfill_20261209_20261216211500
# Only on a new, empty log directory
$id = & "$env:KAFKA_HOME/bin/windows/kafka-storage.bat" random-uuid
& "$env:KAFKA_HOME/bin/windows/kafka-storage.bat" format --standalone -t $id -c config/live-server.properties
./Register-Feed.ps1
```

For the historical snapshot only, run clean_history.py, gold_history.py, score_history.py and verify_history.py in order from src/history_202612162115 with the project root as working directory. Set PYSPARK_SUBMIT_ARGS to --driver-memory 2g pyspark-shell. DuckDB handles cleaning and Spark 4.0.4 aggregates. The active dashboard reads published Gold snapshots.

## Islamabad time and live freshness

Open [Global News Intelligence](http://127.0.0.1:8501/). Live and Replay use Asia/Karachi (PKT, UTC+05:00). The selected day begins at midnight in Islamabad. For example, 8 December 2026 uses 7 December 19:00 UTC up to but excluding 8 December 19:00 UTC. The beginning and end of the archive can be partial local days. Source identifiers, stored timestamps and model inputs retain UTC. Downloaded hour_pkt is local wall time.

The open dashboard refreshes every 30 seconds. Pipeline health shows first publication for each fully reconciled live interval since monitoring began, limited to the last 24 hours. The target is a median of at most 20 minutes from the file label to first Gold publication. A negative value means GDELT supplied an interval before its label. Missing files have no measured delay until reconciled. Check gap warnings and latest source age separately. An unpublished interval cannot improve the measured coverage. This metric excludes browser rendering and the extra wait for finalized model scores.

After registering the existing GDELT tasks, run `./Set-Freshness.ps1` once to stagger the collector and publisher (one minute each) and Gold refresh (two minutes). Keep the signed-in host awake and connected. Polling does not continue during sleep. The snapshot receipt under data/streaming/live/gold/snapshot.json carries first-publication samples through subsequent builds.

Run `.venv/Scripts/python.exe tests/test_freshness.py` and `.venv/Scripts/python.exe tests/test_intelligence.py` from the project directory to retest.
