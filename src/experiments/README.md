# GDELT research experiments

Run in PowerShell from the existing Global_News_Intelligence checkout with its verified historical archives, Silver and Gold snapshot, Kafka broker, cached Windows Spark adapter, project environment and live ledgers. Allow at least 2 GB of additional free disk space for CSV and temporary files. Run one study at a time. Save previous results before rerunning. Source data is excluded from the evidence archive.

```powershell
. ./activate_project.ps1
.venv/Scripts/python.exe src/experiments/storage_study.py
.venv/Scripts/python.exe src/experiments/eda.py
.venv/Scripts/python.exe src/experiments/publication.py
$env:PYSPARK_SUBMIT_ARGS='--driver-memory 640m pyspark-shell'
.venv/Scripts/python.exe src/experiments/spark_study.py
.venv/Scripts/python.exe src/experiments/report.py
```

The report describes the original snapshot. Review narrative values when changing dates, hardware or renewing the live observation. The CSV timing series starts at repeat zero. Spark timing arrays also begin with the first timed pass. The replay manifest stores input IDs and a payload digest. Regeneration changes the publication timestamp and run ID. Each run uses three new topics with independent checkpoint and output directories. Topic metadata persists after message retention expires. The samples in each benchmark JSON contain elapsed seconds, system CPU percent, process-tree RSS bytes and estimated outstanding records, in that order. Pending counts reflect delivery callbacks and sink commits, not broker consumer-group offsets.

For an SQL-only rerun append sql to the Spark command. For a replay-only rerun append stream. No test uses the live topic. The publication audit reads retained Gold logs and compares complete cumulative intervals to the collector and Silver ledgers. Its current time window starts at the end of the backfill. A complete sequence in the ledger does not establish that nothing newer was published upstream.
