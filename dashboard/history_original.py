"""Historical GDELT explorer. Dates and hours are UTC."""
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Global News Intelligence", page_icon="🌐", layout="wide")
ROOT=Path(__file__).resolve().parents[1]
GOLD=ROOT / "data/history_202612162115/gold"
days=sorted([p.name.split("=")[1] for p in (GOLD/"hourly").glob("date=*")])
st.title("Global News Intelligence")
st.caption("Historical GDELT Events · 9 Nov – 16 Dec 2026 UTC · Last export 16 Dec 21:15 UTC")
if not days:
    st.error("Historical Gold tables unavailable.")
    st.stop()
DAY=st.selectbox("UTC date",days,index=len(days)-1,key="day")
if DAY=="2026-12-16":
    st.info("Partial day. The 21:00 UTC hour includes only the 21:00 and 21:15 exports and is excluded from scoring.")
ALERTS = GOLD / "alerts" / f"day={DAY}"
ALL = "All locations"
UNKNOWN = "Unknown location"
DETECTORS = {
    "Robust z-score": ("robust_alert", "robust_z"),
    "Isolation Forest": ("isolation_alert", "isolation_score"),
}
@st.cache_data
def load_data(activity_paths, alerts_path, spikes_path):
    activity = pd.concat([pd.read_parquet(path) for path in activity_paths], ignore_index=True)
    alerts = pd.read_parquet(alerts_path)
    spikes = pd.read_parquet(spikes_path)
    for table in (activity, alerts, spikes):
        table["hour_utc"] = pd.to_datetime(table.hour_utc, utc=True)
    return activity, alerts, spikes


activity_paths = sorted((GOLD / "hourly" / f"date={DAY}").glob("part-*.parquet"))
alerts_path, spikes_path = ALERTS / "alerts.parquet", GOLD / "synthetic_spikes.parquet"
if not activity_paths or not all(path.is_file() for path in (alerts_path, spikes_path)):
    st.error("The historical Gold tables are missing. Run the hourly aggregation and scoring jobs.")
    st.stop()
activity, alerts, spikes = load_data(activity_paths, alerts_path, spikes_path)
activity["location"] = activity.action_country_code.fillna(UNKNOWN)
location = st.selectbox("Filter by action country code", 
                        [ALL, *sorted(activity.action_country_code.dropna().unique()), UNKNOWN], key="location")
activity = activity if location == ALL else activity.loc[activity.location.eq(location)]
selection = alerts if location == ALL else alerts.loc[alerts.action_country_code.eq(location)]
activity_tab, alerts_tab, spikes_tab = st.tabs(["Hourly activity", "Anomaly alerts", "Synthetic spikes"])

with activity_tab:
    metrics = st.columns(3)
    metrics[0].metric("Recorded events", f"{activity.recorded_events.sum():,}")
    metrics[1].metric("Media mentions", f"{activity.media_mentions.sum():,}")
    metrics[2].metric("Unknown-location events", f"{activity.loc[activity.location.eq(UNKNOWN), 'recorded_events'].sum():,}")
    measure = st.radio("Chart measure", ["Recorded events", "Media mentions"], horizontal=True, key="measure")
    field = {"Recorded events": "recorded_events", "Media mentions": "media_mentions"}[measure]
    hours = pd.date_range(DAY, periods=22 if DAY=="2026-12-16" else 24, freq="h", tz="UTC")
    hourly = (activity.groupby("hour_utc")[field].sum().reindex(hours, fill_value=0)
              .rename(measure).rename_axis("Hour (UTC)").reset_index())
    hourly["Hour (UTC)"] = hourly["Hour (UTC)"].dt.strftime("%H:%M")
    chart = px.bar(hourly, x="Hour (UTC)", y=measure, color_discrete_sequence=["#16847D"])
    chart.update_layout(height=360, margin=dict(l=10, r=10, t=18, b=10))
    chart.update_xaxes(tickangle=0, tickmode="array", tickvals=hourly["Hour (UTC)"][::3])
    st.plotly_chart(chart, width="stretch")
    st.caption("Hours use DATEADDED in UTC. Media mentions sum GDELT NumMentions.")
    by_location = (activity.groupby("location", as_index=False)[["recorded_events", "media_mentions"]]
                   .sum().sort_values("recorded_events", ascending=False))
    st.subheader("Activity by location")
    st.dataframe(by_location.rename(columns={"location":"Action country", "recorded_events":"Recorded events",
                                            "media_mentions":"Media mentions"}), width="stretch", hide_index=True)

with alerts_tab:
    st.caption("Training sample · In-sample flags, excluded from evaluation" if DAY < "2026-12-09" else
               "Holdout · Model fitted on 9 November through 8 December UTC")
    st.caption("Countries need activity in at least 270 of 720 training hours. Unknown locations are excluded.")
    detector = st.selectbox("Detector", list(DETECTORS), key="detector")
    flag, score = DETECTORS[detector]
    flagged = selection.loc[selection[flag]].sort_values([score, "hour_utc", "action_country_code"],
                                                       ascending=[False, True, True])
    left, right = st.columns(2)
    left.metric(f"{detector} flags", f"{len(flagged):,}")
    right.metric("Country-hours with insufficient history", f"{(~selection.eligible).sum():,}")
    if flagged.empty:
        st.info("No flagged country-hours for this selection.")
    columns = ["hour_utc", "action_country_code", "observed_events", "baseline_median", score, "reason"]
    details = flagged[columns].copy()
    details["hour_utc"] = details.hour_utc.dt.strftime("%H:%M")
    st.dataframe(details.rename(columns={"hour_utc":"Hour (UTC)", "action_country_code":"Action country",
                                        "observed_events":"Observed events", "baseline_median":"Baseline median",
                                        score:"Score", "reason":"Reason"}), width="stretch", hide_index=True)

with spikes_tab:
    st.caption("Holdout experiment across all dates and countries. Eight baseline scale units added to initially unflagged observations.")
    left, right = st.columns(2)
    left.metric("Spikes caught by robust z-score", f"{spikes.robust_alert.sum()} / {len(spikes)}")
    right.metric("Spikes caught by Isolation Forest", f"{spikes.isolation_alert.sum()} / {len(spikes)}")
    columns = ["hour_utc", "action_country_code", "original_events", "injected_events", "observed_events",
               "robust_z", "robust_alert", "isolation_score", "isolation_alert"]
    results = spikes[columns].copy()
    results["hour_utc"] = results.hour_utc.dt.strftime("%Y-%m-%d %H:%M")
    st.dataframe(results.rename(columns={"hour_utc":"Hour (UTC)", "action_country_code":"Action country",
                                         "original_events":"Original events", "injected_events":"Added events",
                                         "observed_events":"Events after spike", "robust_z":"Robust z-score",
                                         "robust_alert":"Robust z-score caught", "isolation_score":"Isolation score",
                                         "isolation_alert":"Isolation Forest caught"}), width="stretch", hide_index=True)
