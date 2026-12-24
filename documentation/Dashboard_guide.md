# Global News Intelligence | Dashboard guide

Open [the private dashboard](http://127.0.0.1:8501/) on the project computer. It checks local snapshots every 60 seconds while the page is open. All dates, including “Latest,” refer to UTC. The displayed source time is the export label and can differ from the actual publication time.

## Reading the dashboard

1. Choose **Live** to see the combined historical and streaming dataset. **Replay** uses a separate topic and separate tables. It never displays the live model’s alerts.
2. Choose **Latest** to follow the newest UTC date containing events. A specific date stays fixed. Choose an action location to filter the headline totals, hourly chart, media indicators and alerts. The map and ranking preserve worldwide context.
3. In **Overview**, switch between event counts and share of the day’s global reporting. Hover over a polygon for counts and share. Unknown geography is included in the denominator. The hourly baseline uses prior observations at the same UTC hour. The global line sums the available country medians.
4. **Media & events** shows the distribution of reporting tone, shares of conflict-related reporting and CAMEO root-code frequencies. Mentions are summed event metadata, not unique articles.
5. **Anomaly explorer** shows flagged country-hours, their observed count, baseline, thresholds, feature deviations, evaluation period and the first and last contributing export IDs. An alert describes unusual reporting activity. A dash means no matching scores are available. Training flags are in-sample. Download a filtered CSV for review.
6. **Pipeline health** shows the age of each stage’s most recent reported check, lag from Spark’s latest recorded trigger, checkpoint status, last batch counts and model coverage. An idle trigger can legitimately show zero throughput.

## Freshness

Gold normally checks every five minutes. Kafka collection and scoring run on separate schedules. The model waits for finalized hours with adequate baseline coverage, including a two-hour lateness allowance. Snapshot hashes prevent scores from another Gold revision appearing while a new one is calculated. The 30-minute warning checks source and Gold timestamps independently of job success. During recovery the most recent available date can be earlier than today.

## Starting after sign-in

The dashboard is an on-demand Windows task. After a reboot, sign in, run the following PowerShell command and open the local address above.

```powershell
Start-ScheduledTask -TaskName 'GDELT Dashboard'
Get-ScheduledTask -TaskName 'GDELT*' | Select-Object TaskName, State
```

The dashboard listens on 127.0.0.1 only. The laptop must be awake and connected for live data. This does not publish a public website.

## Map references

Boundaries are adapted from [Natural Earth 1:50m Admin 0](https://www.naturalearthdata.com/downloads/50m-cultural-vectors/50m-admin-0-countries-2/). The crosswalk uses [GeoNames country information](https://download.geonames.org/export/dump/countryInfo.txt) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The map combines West Bank and Gaza for the PSE polygon. Legacy codes without a reliable current mapping are retained separately. Entries with no polygon remain in the ranking. The map represents country-level reporting volume and is unsuitable for pinpointing incidents.
