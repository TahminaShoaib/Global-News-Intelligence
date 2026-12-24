# Global News Intelligence · Advanced tools

Open the [dashboard](http://127.0.0.1:8501/), choose a date and action location, select **Intelligence**, then choose a tool. All times below use Islamabad time. For a complete historical example try 8 December 2026 and All locations, then switch to Pakistan.

| Tool | What it does |
|---|---|
| Intelligence briefing | Summarizes recorded volumes and the strongest available modelled spike. Local TF-IDF and K-means group actor and place terms in a sample of up to 800 recent unique article URLs. One representative source accompanies each group when a valid link is available. |
| Conflict watch | Flags unusually high verbal or material conflict reporting. Requires seven previous observations in the same hour over the prior 28 days. The rule requires five extra conflict rows, at least twice the median and an increase of ten percentage points in conflict share. These thresholds are exploratory. |
| Event heatmap | Explore geographic bins of 1, 2, 5 or 10 degrees. Switch to conflict rows and zoom. GDELT coordinates can be regional centroids. |
| Country network | Shows the strongest undirected cross-country Actor1 and Actor2 pairs. Choose cooperation, conflict or all records. The location filter describes where the action was coded. Actor affiliations are separate. |
| 24-hour forecast | Projects event counts for the next 24 hours after the last finalized hour. Check the previous-week comparison and download the hourly data. |
| Advanced search | Combine actor, organization, code, place, publisher, URL, category, tone and time filters. Up to 300 results are displayed. |
| Event ticker | Cycles through the latest article-linked reporting rows for the selected day. Live and Latest follow the current publication. Hover to pause. |
| Country profile | Compares up to 28 complete days of reporting volume, tone and conflict share. Select the country inside the profile. |
| Source diversity | Shows concentration of distinct URLs by host. Effective host count equals one divided by the sum of squared URL shares. Shared ownership, syndication and repeated coverage can affect interpretation. |
| Time playback | Play or scrub through hourly geographic counts for the selected day. Colors and marker sizes use one scale across hours. |

The dashboard reads local event metadata. It does not fetch or summarize full article text. Article links open third-party sites. Conflict signals and actor pairs describe coded reporting. Independent confirmation is essential before interpreting a crisis. Recent data can be provisional. Replay is isolated and may lack sufficient history for a forecast.

## Forecast evaluation

For each hourly target, take the median count from the same hour one, two and three weeks earlier. Require at least two available weeks. For each of 14 full Islamabad days from 3 through 16 December 2026, the evaluation excluded the target day and all subsequent observations from the input. All 672 hourly predictions matched an independent calculation. Lower mean absolute error is better.

| Scope | Predictions | Median forecast MAE | Previous-week MAE |
|---|---:|---:|---:|
| Worldwide | 336 | 370.64 | 503.28 |
| Pakistan | 336 | 47.43 | 62.45 |

The in-app comparison uses the trailing seven days, so its values change with the selected date. These retrospective results cover two scopes in one short period. They do not guarantee future performance or predict real-world incidents. Raw predictions and errors are in Forecast_backtest_PKT.csv.
