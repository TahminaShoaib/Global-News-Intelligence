# Detecting surges in GDELT reporting

17 December 2026 · Global News Intelligence · count_spikes_v2

The logistic model detected 774 more simulated surges than Robust Z in 3,000 paired test cases. Both flagged about 4.2% of all unmodified test hours. The new detector runs as a separate comparison because source concentration and variation in news coverage can produce large counts without independent confirmation.

## Results on the frozen test pairs

| Detector | Validation F1 | Detected | Precision | Recall | F1 | Unmodified test rows flagged |
|---|---:|---:|---:|---:|---:|---:|
| robust_z | 0.500 | 1128 | 75.05% | 37.60% | 0.501 | 4.22% |
| isolation_score | 0.292 | 525 | 76.64% | 17.50% | 0.285 | 4.35% |
| logistic | 0.716 | 1902 | 83.38% | 63.40% | 0.720 | 4.19% |
| boosting | 0.714 | 1910 | 83.41% | 63.67% | 0.722 | 4.53% |

Logistic regression won by validation F1. Boosting performed slightly better on the original test and the additional stress test. Switching based on those results would compromise the comparison. On the 3,000 paired originals the logistic detector flagged 379 versus 375 for Robust Z. Their 12.63% and 12.50% control rates differ from the last column because the control sample excludes observations with fewer than three events. Some originals may already contain genuine anomalies.

The logistic detector recovered 41.3%, 65.6% and 83.3% at two, three and five times the original count. It missed 1,098 injected spikes. The recall gain of 25.8 percentage points has a descriptive 95% interval of 23.6 to 28.7 points after resampling paired days 5,000 times. Just six test days limit that interval's generality.

On 9–15 December UTC, 42,066 eligible observations supported another 3,000 pairs. Logistic recall reached 63.8% versus 39.8% for Robust Z. The gain was 24.0 points with a day-resampling interval of 21.7–26.4. A separate stress test on those dates included counts starting at one and randomized Poisson increases. Logistic recall was 57.5%, versus 40.6% for Robust Z. Both tests are retrospective. The stress generation process resembles the training simulation.

## Training and controls

The original UTC boundaries preserve comparability. Training covered 9–26 November with a 14-day warmup and 21,220 eligible country-hours. Validation covered 27 November–2 December with 35,060 eligible rows. The main test covered 3–8 December with 35,769 eligible rows. Dashboard and review times use Islamabad time.

Each positive training count was paired with an independent synthetic increase of at least three events. The simulator also updated the global denominator. Features cover log-count excess, dispersion, lagged changes, prior rolling log counts and smoothed reporting shares over 6, 48 and 168 hours, and the same hour one week earlier. Historical windows exclude the current row. The label, source identifiers and injected factor are excluded. The logistic pipeline imputes training medians, standardizes and fits L2-regularized regression. The alternative used histogram gradient boosting.

The new models used maximum validation F1 under a 5% cap on all unmodified validation rows and an additional 12% cap on paired controls. The original detectors kept their frozen thresholds. The selected cutoff was 0.651590. Neither constraint guarantees future rates. Previously examined test data make the later replication important. Balanced experimental precision does not estimate the probability of a real incident.

## Real alerts and source review

Alert_evidence_PKT.csv reconciles 1,998 event IDs across 24 baseline alerts and the six highest scoring new-only test alerts. All 30 counts matched the archive. The sample is deliberately selected. It cannot estimate population precision. Nineteen cases had an accessible article title or content for at least one sampled URL. Seven had rows but no accessible sampled source, and four had no event rows. A headline alone cannot validate the GDELT geographic assignment. Source numbers in the worksheet refer to the two URL columns. Notes are analyst observations from sampled sources and metadata.

* Estonia had 92 rows, 84 from one URL. [The National](https://www.thenationalnews.com/news/mena/2026/12/06/estonia-leads-nordic-baltic-push-for-deeper-defence-co-operation-with-gulf/) provides context for Baltic and Gulf relations. The alert merits review for source concentration.
* The Bahamas sample with 77 rows spans 15 URLs. [The Tribune](https://www.tribune242.com/news/2026/dec/08/bahamas-and-uk-chart-a-course-for-safer-seas/) covers a maritime agreement. The total cannot be assigned to that story alone.
* Somalia had 53 rows from one URL whose article could not be verified. Four Isolation Forest examples had zero counts. A spike classifier will not identify those reporting drops.

## Operations

In Anomaly explorer select **Count spikes · logistic** or **New spikes only**. The latter excludes both baseline detectors. Baseline totals remain unchanged. The existing two-minute scoring task checks the frozen model and Gold hashes and writes count_spikes.parquet with its own receipt. Dashboard comparisons require matching source hashes and aligned keys. Scores apply only to finalized eligible hours. Failed comparisons leave baseline artifacts intact.

From the activated project root run `python tests/verify_spikes.py` and `python tests/test_comparison.py`. The training script in src/models/spike_model.py refuses to overwrite the frozen model. The versioned model folder includes metrics, paired predictions and source evidence. The reviewed CSV is saved separately to preserve analyst annotations. Reassess performance on prospectively labeled alerts before changing the primary detector.
