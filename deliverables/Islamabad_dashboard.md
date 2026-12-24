## Islamabad time and live freshness

Open [Global News Intelligence](http://127.0.0.1:8501/). Live and Replay use Asia/Karachi (PKT, UTC+05:00). The selected day begins at midnight in Islamabad. For example, 8 December 2026 uses 7 December 19:00 UTC up to but excluding 8 December 19:00 UTC. The beginning and end of the archive can be partial local days. Source identifiers, stored timestamps and model inputs retain UTC. Downloaded hour_pkt is local wall time.

The open dashboard refreshes every 30 seconds. Pipeline health shows first publication for each fully reconciled live interval since monitoring began, limited to the last 24 hours. The target is a median of at most 20 minutes from the file label to first Gold publication. A negative value means GDELT supplied an interval before its label. Missing files have no measured delay until reconciled. Check gap warnings and latest source age separately. An unpublished interval cannot improve the measured coverage. This metric excludes browser rendering and the extra wait for finalized model scores.

After registering the existing GDELT tasks, run `./Set-Freshness.ps1` once to stagger the collector and publisher (one minute each) and Gold refresh (two minutes). Keep the signed-in host awake and connected. Polling does not continue during sleep. The snapshot receipt under data/streaming/live/gold/snapshot.json carries first-publication samples through subsequent builds.

Run `.venv/Scripts/python.exe tests/test_freshness.py` and `.venv/Scripts/python.exe tests/test_intelligence.py` from the project directory to retest.
