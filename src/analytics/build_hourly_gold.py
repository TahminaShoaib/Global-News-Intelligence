"""Publish and verify the one-day GDELT country-hour indicators."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).resolve().parents[2]
DAY = "2026-12-08"
REPORTS = PROJECT / "reports/phase_1"
SILVER = PROJECT / "data/silver" / f"date={DAY}"
GOLD = PROJECT / "data/gold/hourly" / f"date={DAY}"


def file_uri(path):
    return path.resolve().as_uri().replace("%3D", "=")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def build(spark):
    quality = json.loads((REPORTS / f"silver_quality_{DAY}.json").read_text())
    events = (spark.read.parquet(file_uri(SILVER))
              .withColumn("hour_utc", F.date_trunc("hour", "DATEADDED"))
              .withColumn("action_country_code", F.when(
                  F.length(F.trim("ActionGeo_CountryCode")) > 0, F.trim("ActionGeo_CountryCode"))))
    require(not events.where(F.col("hour_utc").isNull() |
                (F.to_date("hour_utc") != F.lit(DAY).cast("date"))).take(1), "Unexpected Silver timestamp")
    quad_columns = ["quad1_events", "quad2_events", "quad3_events", "quad4_events", "unknown_quad_events"]
    known_quad = F.coalesce(F.col("QuadClass").isin(1, 2, 3, 4), F.lit(False))
    metrics = events.groupBy("hour_utc", "action_country_code").agg(
        F.count("*").alias("recorded_events"),
        F.sum("NumMentions").alias("media_mentions"),
        F.count("NumMentions").alias("events_with_mentions"),
        F.round(F.avg("AvgTone"), 8).alias("average_event_tone"),
        F.count("AvgTone").alias("events_with_tone"),
        *[F.count_if(F.col("QuadClass") == i).alias(f"quad{i}_events") for i in range(1, 5)],
        F.count_if(~known_quad).alias("unknown_quad_events"),
    )
    for i in range(1, 5):
        metrics = metrics.withColumn(f"quad{i}_share", F.round(
            F.try_divide(F.col(f"quad{i}_events"), F.col("recorded_events") - F.col("unknown_quad_events")), 8))
    metrics = metrics.withColumn("country_label", F.coalesce("action_country_code", F.lit("Unknown")))

    GOLD.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="gold-hourly-", dir=GOLD.parent) as directory:
        stage = Path(directory) / "parquet"
        metrics.coalesce(1).write.parquet(file_uri(stage))
        result = spark.read.parquet(file_uri(stage))
        totals = result.agg(
            F.count("*").alias("country_hour_rows"),
            F.countDistinct("hour_utc").alias("observed_hours"),
            F.countDistinct("action_country_code").alias("known_country_codes"),
            F.sum("recorded_events").alias("recorded_events"),
            F.sum(F.when(F.col("action_country_code").isNull(), F.col("recorded_events")).otherwise(0))
                .alias("unknown_country_events"),
            F.sum("media_mentions").alias("media_mentions"),
            F.sum("events_with_mentions").alias("events_with_mentions"),
            F.sum("events_with_tone").alias("events_with_tone"),
            *[F.sum(name).alias(name) for name in quad_columns],
        ).first().asDict()
        by_hour = result.groupBy("hour_utc").agg(F.sum("recorded_events").alias("count"))
        expected = events.groupBy("hour_utc").count()
        require(not by_hour.exceptAll(expected).take(1) and not expected.exceptAll(by_hour).take(1),
                "Gold and Silver disagree by hour")
        require(totals["observed_hours"] == 24, "Expected all 24 observed UTC hours for this pilot")
        require(totals["recorded_events"] == quality["rows"] and
                totals["unknown_country_events"] == quality["missing_action_country"], "Silver totals disagree")
        require(sum(totals[name] for name in quad_columns) == totals["recorded_events"], "QuadClass totals disagree")
        require(totals["events_with_tone"] == quality["rows"] - quality["missing_tone"], "Tone denominator disagrees")
        if GOLD.exists():
            existing = spark.read.parquet(file_uri(GOLD))
            require(existing.schema == result.schema and not existing.exceptAll(result).take(1)
                    and not result.exceptAll(existing).take(1), "Existing Gold partition differs from this run")
            verification = "Existing Gold partition matches the new result"
        else:
            stage.rename(GOLD)
            verification = "Verified and published Gold Parquet partition"
    totals["known_country_events"] = totals["recorded_events"] - totals["unknown_country_events"]
    report = {
        "utc_day": DAY,
        "input": str(SILVER.relative_to(PROJECT)),
        "output": str(GOLD.relative_to(PROJECT)),
        "totals": totals,
        "notes": [
            "Hours use DATEADDED in UTC. The table contains observed country-hour combinations.",
            "Country codes come from ActionGeo_CountryCode. Unknown location is a separate group.",
            "Media mentions sum NumMentions. Tone averages supplied event-level AvgTone values.",
            "QuadClass shares use counts of events with known QuadClass values as denominator.",
        ],
    }
    report_path = REPORTS / f"gold_hourly_quality_{DAY}.json"
    with TemporaryDirectory(dir=REPORTS) as directory:
        staged_report = Path(directory) / report_path.name
        staged_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        staged_report.replace(report_path)
    print(json.dumps({**report, "verification": verification}, indent=2))


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("GDELT hourly Gold")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.hadoop.fs.defaultFS", "file:///").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        build(spark)
    finally:
        spark.stop()
