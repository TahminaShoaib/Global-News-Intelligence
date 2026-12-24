# Live Gold and country-hour features

The Windows task **GDELT Gold Refresh** checks for updates every five minutes while the user is signed in. The original historical dashboard and model are unchanged. The new snapshots are ready for a separate scoring job.

## Monitor

```powershell
Set-Location D:\BigDataPlatform\projects\Global_News_Intelligence
Get-ScheduledTaskInfo 'GDELT Gold Refresh'
Get-Content checkpoints/gold/status.json
Get-Content data/streaming/live/gold/snapshot.json
Get-Content logs/gold-refresh.log -Tail 8
```

Inspect the last successful check, source timestamp, unconfirmed files and scheduled task result together. A successful check with no changes leaves the previous snapshot in place. If the collector is offline, an unchanged snapshot does not prove the upstream feed is current.

## Data contract

The two independent tables are `data/streaming/live/gold/country_hour.parquet` and `data/streaming/replay/gold/country_hour.parquet`. Live includes the frozen historical and backfill data. Replay contains only replayed records. Each row represents one UTC reporting hour and one action country. GDELT country codes remain in their source coding system. Unknown geography is included in global totals and excluded from scoring.

Spark SQL computes additive aggregates from the historical cache and committed Silver parts. A DuckDB check removes live IDs already present in history. When Silver changes, the job reaggregates the streaming data and rebuilds the feature grid, so delayed records can also correct later lags. This simple local design costs more as history grows. The output file is replaced atomically after readback. The JSON receipt is written afterward.

| Field | Meaning |
|---|---|
| observed_events | Events received so far. Use with received_intervals and hour_status. |
| complete_hour | All four source exports reconciled with Silver and the UTC hour has ended. |
| hour_status | Provisional while the hour is open or awaiting the two-hour lateness allowance. A closed hour with missing coverage is a gap. Final requires full coverage and two hours of subsequent event time and wall time. |
| event_count, log_event_count | Count and natural log of one plus count. Incomplete hours have null counts for modelling. |
| global_share | Fraction of worldwide reporting including unknown locations in the denominator. |
| avg_tone, article_mean, source_mean | Means over nonmissing event values. Denominators are stored separately. |
| conflict_share | QuadClass 3 or 4 as a fraction of valid QuadClass values. Four individual shares are included. |
| lag_1h, lag_24h | Counts at the exact previous hour and prior day. Missing coverage results in null. |
| rolling_median, rolling_mad | Median and median absolute deviation over the previous 28 matching UTC hours of day, requiring at least 14 valid observations. Log versions use log-transformed counts. |
| hour, weekday | UTC hour and weekday, Monday zero, with sine and cosine features. |
| eligible_for_scoring | Final, known country, at least 14 days since first observation, 80% prior 14-day feed coverage and a valid same-hour baseline. |

The model must use the eligibility flag. Replay with only one export intentionally has no eligible hours. Use an as-of snapshot for prospective evaluation because a late correction can change a previously published historical feature.

## Verification and controls

```powershell
.venv/Scripts/python.exe tests/test_gold.py
.venv/Scripts/python.exe tests/verify_gold.py
# Request an extra refresh after Silver catches up
Start-ScheduledTask 'GDELT Gold Refresh'
# Pause and resume future scheduled checks
Disable-ScheduledTask 'GDELT Gold Refresh'
Enable-ScheduledTask 'GDELT Gold Refresh'
```

Run the reconciliation after Silver and Gold have caught up. It compares the current snapshots with the original historical results and Silver source rows. If overlapping historical IDs are present the independent verifier stops for manual review. On a new installation, first restore the fixed historical inputs and both Silver sinks, then run Register-Gold.ps1.
