# Global News Intelligence · Dashboard field guide

Open [the local dashboard](http://127.0.0.1:8501/). Choose Live or Replay, an Islamabad date and an action location. Latest follows the newest published day. The dashboard checks for a new snapshot every 30 seconds while open.

| View | What to do |
|---|---|
| Overview | Check the busiest finalized hour. Compare like-for-like hours with the previous day and week. Click a country on the world map or use the location selector. The map and ranking retain worldwide context. |
| News feed | Filter the selected day by hour or category. Search URL text, actors or places. The external links are from GDELT. Open Publisher breakdown to see host counts and export up to 200 displayed URLs. |
| Historical trends | Select a range, then compare up to five locations. Choose events, mentions, mean tone or conflict share. Enable partial days deliberately for the current day. |
| Media & events | Inspect tone, interaction classes and CAMEO categories. Mean tone summarizes reporting language. |
| Anomaly explorer | Choose a detector and a flagged country-hour. Compare recorded volume, prior median and detector thresholds. Enable supporting articles to inspect source concentration. |
| ML performance | Compare validation, test, replication and stress experiments. Confusion counts describe simulated spikes. They cannot establish real-world incident accuracy. |
| Pipeline health | Check missing intervals, first publication time, processing latency, Kafka lag, Spark heartbeat and last scored hour. The 20-minute target uses the GDELT interval label. Early releases can yield negative delays when a file arrives ahead of its stated time. |
| Reports | Download a daily PDF, the selected hourly data and any eligible model scores. For a multi-day extract use Historical trends. |

## Interpreting the numbers

Daily totals include provisional records. The comparison uses only finalized hours with corresponding finalized observations in the prior period. A missing comparison means there was insufficient matching history. The live pipeline permits late arrivals, so scoring normally trails the newest source time.

Event rows are distinct GDELT records. Many rows can refer to the same article. Source counts use distinct URLs and hosts, which can include syndication. The feed shows a representative event per URL. A reporting spike calls for source review before drawing conclusions about what happened.

PKT is UTC+05:00. The original model training dates and source file identifiers retain UTC. Replay is separate from live data and has no production model predictions. Model evaluation always describes the fixed historical experiments.
