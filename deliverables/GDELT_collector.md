# GDELT Events collector

Windows Task Scheduler runs **GDELT Events Collector** every two minutes under the signed-in user. It checks the GDELT Events feed and downloads newly published quarter-hour files. The machine must be awake and online. After downtime, the collector checks for missing intervals after the fixed historical cutoff of 2026-12-16 21:15 UTC. It prioritizes the newest export and attempts up to 192 older intervals per run.

## Monitor

Run in PowerShell.

```powershell
Set-Location D:\BigDataPlatform\projects\Global_News_Intelligence
Get-ScheduledTaskInfo -TaskName 'GDELT Events Collector'
Get-Content checkpoints\gdelt_events\status.json
Get-Content checkpoints\gdelt_events\poll.log -Tail 8
```

Check the timestamp as well as the state. A report older than ten minutes warrants checking Task Scheduler, power and connectivity. A current report means no outstanding gaps through the reported feed timestamp. A degraded report indicates gaps, a regressed feed or a release more than 45 minutes old. Errors are logged and the next scheduled run retries. The collector stops writing data below 2 GB free space. Monitor disk usage because archives are retained.

## Storage and recovery

ZIP and extracted TSV files live under `data/bronze/events/live/YYYY-MM-DD`. Use committed rows in `checkpoints/gdelt_events/ledger.sqlite`, table `exports`, as the handoff for downstream processing. Each source timestamp is unique. Checks cover manifest size, MD5, ZIP integrity, member name and 61 fields. A database commit follows publication of both files. Back up the ledger and live files together. The collector does not continuously recheck previously committed files for manual deletion.

## Controls

```powershell
# Pause future checks
Disable-ScheduledTask -TaskName 'GDELT Events Collector'
# Resume checks and poll immediately
Enable-ScheduledTask -TaskName 'GDELT Events Collector'
Start-ScheduledTask -TaskName 'GDELT Events Collector'
# Offline recovery test from the project directory
.venv\Scripts\python.exe tests\test_live_events.py
```

This stage collects Bronze data. The existing dashboard, model and historical tables stay on their frozen snapshot.
