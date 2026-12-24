# Global News Intelligence | Proposal audit

17 December 2026 · Read-only assessment of the local project. The original proposal and project copy have identical SHA-256 hashes, 0501B5815ACF4C71C5A1CCCF5A32B6F0F0DAE0C3A324E93C358E2BC817D65189.

## Findings against the master PDF

| Proposal | Evidence and outstanding work |
|---|---|
| pp. 2–3 • Dataset | Both inventories contain 3,638 consecutive verified intervals from 9 Nov 00:00 to 16 Dec 21:15 UTC. Preserve the frozen 30 days and separate backfill. First live interval 16 Dec 21:30 UTC verified independently. The 24-hour observation is outstanding. Mentions, GKG, a longer historical period and a second broker are optional. |
| p. 4 • Quality | Fresh Silver scan found 3,792,427 distinct IDs across 3,638 source files. Zero null event dates, DATEADDED timestamps, tone values, root codes or URLs. Zero observed invalid QuadClass or Goldstein ranges, negative mention/source/article counts or out-of-range action coordinates. 105,069 unknown action countries (2.77%) retained. Automate these checks. Document the numeric ID conversion versus the proposal’s string key. Add the FIPS–ISO crosswalk, explicit file ID, collection time and replay flag to the common schema. |
| pp. 5–6 • Steps 1–2 | Python 3.12.16 and Spark 4.0.4 differ from the planned 3.11 and 3.5.x. The test references the matching Spark 4.0.4 Scala 2.13 connector. Document the native Kafka setup, DuckDB cleaning and Spark aggregation. DuckDB 2.0.1 is installed but absent from both dependency files. No Git repository or root README detected. Include historical acquisition scripts and scheduler installation instructions in the reproducible project. No need to downgrade solely to match the initial plan. |
| p. 6 • Step 3 | The two-minute Bronze collector verifies size, MD5, ZIP and field count and tracks intervals in SQLite. It requests the master index for known gaps. Add periodic reconciliation independent of the newest feed entry. Keep downloaded and broker-published states distinct. Publish JSON keyed by event ID, verify every acknowledgement, retain failures for retry and reconcile counts before marking publication complete. A malformed file currently blocks the whole interval. Retain failed input and explain quarantine handling. |
| p. 6 • Steps 4–5 | The synthetic test creates a new topic and checkpoint per run. Implement a real Events consumer, explicit schema, 30–60 second trigger, stable checkpoints, late-data policy, watermarked deduplication, cross-window reconciliation and partition repair. Test replay, duplicate input, delayed events and restart on the same checkpoint. Compact files and publish complete snapshots atomically. |
| p. 7 • Steps 6–8 | Gold sums to 3,792,427 events, 17,837,035 mentions and 910 observed hours. The partial final hour is excluded from scoring. Finish source/article distributions, CAMEO breakdowns, tone quantiles and late-arrival analysis. Add global share, combined conflict share, article mean, lags, past-only rolling statistics, time features and explicit feed coverage. Distinguish missing feed data from a true zero. Schedule 5–15 minute refreshes and finalize after lateness handling. |
| p. 8 • ML | A count-based robust baseline and single-input Isolation Forest exist. The saved model trains on 720 hours and evaluates 189 later hours. Keep this as a baseline. Implement log-count scoring, multivariate features, training-only imputation, missingness indicators, validation-only threshold selection and frozen preprocessing, feature order and model metadata. The current 270 active hours rule measures activity rather than feed availability. |
| p. 9 • Evaluation | Run CSV versus Snappy Parquet on identical queries with 3–5 repetitions, cold/warm timings, median and IQR. Measure controlled replay throughput, lag, resources, restart integrity and freshness. Evaluate varied synthetic spikes with causal feature recomputation, precision, recall, F1 and PR-AUC on controlled labels. Report unmodified alert rates and review 20–30 real alerts. The current 100/100 and 99/100 spike hits are limited to selected initially unflagged cases. |
| p. 10 • Steps 9–10 | Historical date and country filters, trends, alerts and spike views exist. Add LIVE/REPLAY labels, map, global-share toggle, tone and composition panels, provenance, latest refresh, provisional-hour indicators, lag, completeness, rejects and a 30-minute stale warning. The collector’s 45-minute source check is separate from dashboard freshness. |
| pp. 11–13 • Delivery | Supply a reproducible setup, model and system evaluation evidence, final technical report and 5–8 minute demonstration. Local private deployment satisfies the proposal. Always-on cloud hosting is a separate user goal. |

## Proposed evaluation split

Use the frozen 30-day dataset in UTC. Train 9–26 November, validate 27 November–2 December and test 3–8 December. The existing baseline used all these dates for fitting. Refit from scratch for this experiment and disclose earlier exploration. Reserve future unseen observations for a stronger prospective check.

## Order of work

1. Preserve current snapshots. Package the acquisition code, dependency lock, setup and field definitions.
2. Establish the message schema, topic, publication ledger and acknowledgment rules before implementing the live producer and replay path.
3. Run the Spark restart and duplicate/late-data tests, then reconcile all unique valid IDs.
4. Complete features, validation, frozen scoring and dashboard refresh.
5. Collect at least 24 hours of polling evidence and measure end-to-end freshness once dashboard publication is active. Report actual available-file coverage, median freshness and limitations against the proposal’s 95% and 20-minute targets.
6. Complete experiments, write-up and demonstration. The streaming recovery and measured performance report criteria on page 13 are still open.
