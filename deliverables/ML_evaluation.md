# Global News Intelligence | Detector evaluation

**Release events_v1_20261109** · UTC · Frozen thresholds · 17 December 2026

The robust detector recovered 1,128 of 3,000 injected count spikes. Isolation Forest recovered 525. The latter examines multiple dimensions of reporting, so count spikes alone do not evaluate its response to other kinds of change. Retain the robust detector as the primary count-spike baseline and show the two detector flags separately.

## Temporal protocol

| Period | UTC dates in 2026 | Eligible country-hours |
|---|---|---:|
| Training | Nov 9–26 | 21,220 |
| Validation | Nov 27–Dec 2 | 35,060 |
| Test | Dec 3–8 | 35,769 |

The 60/20/20 split refers to calendar time. Nov 9–22 established country baselines, leaving 96 hours in the fit period with eligible observations. Previous experiments used these dates, so the test is a retrospective comparison. A prospective study needs later unseen data.

The rolling log-count baseline uses up to 28 earlier observations at the same UTC hour and requires 14. The robust score divides log-count deviation by log MAD divided by 0.6745. With zero MAD, the scale is log(1 + 1/sqrt(1 + raw median)). A robust alert also needs a raw increase of at least three events.

Isolation Forest uses 100 trees, automatic contamination and seed 42. The 15 input features cover log count, global share, tone, conflict share, article and source means, two log lags, two log changes, robust score and four cyclic time encodings. Training medians and missingness indicators are stored in the fitted pipeline. Larger negative score_samples values after sign reversal indicate more unusual observations. Feature deviations are descriptive training-relative distances, not causal attributions.

## Controlled evaluation

In each validation and test period, 3,000 eligible original observations with at least three events were paired with one modified copy each. Each factor was used 1,000 times per period. The copies scale reporting volume while holding composition constant. Global totals, shares, log counts, changes and robust scores are recomputed. Each intervention is independent, so prior observations remain unchanged. The untouched data are retained separately.

Thresholds maximize validation F1 on the candidate grid subject to a 5% maximum flag rate per detector on unmodified validation rows. This cap and the minimum count increase were implementation choices. Neither cap guarantees a future alert rate. Both thresholds were frozen before evaluating the test pairs.

| Metric | Robust Z | Isolation Forest |
|---|---:|---:|
| Threshold | 2.326787 | 0.566680 |
| Validation F1 | 0.500 | 0.292 |
| Test precision | 75.05% | 76.64% |
| Test recall | 37.60% | 17.50% |
| Test F1 | 0.501 | 0.285 |
| Test PR-AUC, trapezoidal | 0.749 | 0.686 |
| Test average precision | 0.745 | 0.686 |
| Recall at 2× | 27.0% | 10.7% |
| Recall at 3× | 36.2% | 16.7% |
| Recall at 5× | 49.6% | 25.1% |
| Unmodified test flags | 1,511 | 1,556 |
| Unmodified test flag rate | 4.22% | 4.35% |

The paired labels measure whether an observation was modified. Unmodified rows can contain natural anomalies. Precision on the balanced pairs cannot establish real-world accuracy. Manual review of 20–30 alerts and a prospective reliability run remain open. The earlier pilot used selected unflagged controls and much larger additive spikes, so its hit rates are not directly comparable.

## Operations

The Windows task **GDELT Anomaly Scoring** checks Gold every two minutes while signed in. The job verifies model integrity and feature order. On a changed Gold file it rescores the eligible snapshot, including corrections to earlier hours, and atomically replaces the Parquet file. A successful scoring job can still be reading stale Gold. Compare timestamps across stages.

```powershell
Set-Location D:\BigDataPlatform\projects\Global_News_Intelligence
Get-Content checkpoints/scoring/status.json
Get-Content data/streaming/live/gold/anomaly_scores.json
Get-Content models/events_v1_20261109/metrics.json
.venv/Scripts/python.exe tests/verify_scores.py
```

The scored file is data/streaming/live/gold/anomaly_scores.parquet. Use the period column to distinguish fit, validation, test and post-test rows. Post-test includes historical backfill. The two-hour lateness allowance and eligibility checks exclude provisional periods. The historical dashboard has not been switched to this file.
