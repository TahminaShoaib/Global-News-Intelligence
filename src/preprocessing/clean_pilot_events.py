"""Build and verify the Silver Parquet partition for the frozen one-day pilot."""
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, Window, functions as F, types as T

PROJECT = Path(__file__).resolve().parents[2]
DAY = "2026-12-08"
BRONZE = PROJECT / "data/bronze/events/phase_1_pilot" / DAY
REPORTS = PROJECT / "reports/phase_1"


def schema(name):
    path = PROJECT / "config" / f"gdelt_{name}_spark_schema.json"
    return T.StructType.fromJson(json.loads(path.read_text(encoding="utf-8-sig")))


def file_uri(path):
    return path.resolve().as_uri().replace("%3D", "=")


def publish_partition(spark, staged, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        staged.rename(destination)
        return "published"
    old = spark.read.parquet(file_uri(destination))
    new = spark.read.parquet(file_uri(staged))
    if old.schema != new.schema or old.exceptAll(new).take(1) or new.exceptAll(old).take(1):
        raise RuntimeError(f"Existing partition differs from this run: {destination}")
    return "matches existing partition"


def clean(spark):
    pilot = json.loads((REPORTS / f"one_day_pilot_{DAY}.json").read_text())
    expected = {f"{item['interval_utc']}.export.CSV": item for item in pilot["files"]}
    paths = sorted(BRONZE.glob("*.export.CSV"))
    if len(expected) != 96 or set(path.name for path in paths) != set(expected):
        raise ValueError("Extracted inputs differ from the verified 96-file pilot manifest.")
    for path in paths:
        entry = expected[path.name]
        if entry["status"] != "verified" or path.stat().st_size != entry["extracted_bytes"]:
            raise ValueError(f"Unexpected pilot input: {path.name}")

    raw_schema, typed_schema = schema("raw"), schema("analytical")
    if len(raw_schema) != 61 or raw_schema.names != typed_schema.names:
        raise ValueError("Raw and analytical schema columns must match in source order.")

    raw = (spark.read.text([file_uri(path) for path in paths])
           .withColumnRenamed("value", "raw_line")
           .withColumn("source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
           .withColumn("source_interval_utc", F.substring("source_file", 1, 14))
           .withColumn("fields", F.split("raw_line", "\t", -1)))
    values = raw.select("raw_line", "source_file", "source_interval_utc",
                        F.size("fields").alias("field_count"),
                        *[F.get("fields", i).alias(name) for i, name in enumerate(raw_schema.names)])
    event_timestamp = F.try_to_timestamp("DATEADDED", F.lit("yyyyMMddHHmmss"))
    event_date = F.try_to_timestamp("SQLDATE", F.lit("yyyyMMdd")).cast("date")
    event_id = F.expr("try_cast(GLOBALEVENTID AS BIGINT)")
    dates = values.withColumn("parsed_event_date", event_date).withColumn("ingested_at", event_timestamp)
    checked = dates.withColumn("reason",
        F.when(F.col("field_count") != 61, "wrong_field_count")
         .when(~F.coalesce(F.col("GLOBALEVENTID").rlike(r"^[0-9]+$"), F.lit(False)) | event_id.isNull(), "invalid_event_id")
         .when(~F.coalesce(F.col("DATEADDED").rlike(r"^[0-9]{14}$"), F.lit(False)) |
               F.col("ingested_at").isNull(), "invalid_ingestion_timestamp")
         .when(F.to_date("ingested_at") != F.lit(DAY).cast("date"), "outside_pilot_ingestion_date")
    ).cache()
    try:
        total = checked.count()
        if total != pilot["rows"]:
            raise ValueError(f"Input row mismatch: {total} vs {pilot['rows']}")
        quarantine = checked.where("reason IS NOT NULL").select(
            "source_file", "source_interval_utc", "reason", "raw_line")
        reasons = {row.reason: row["count"] for row in quarantine.groupBy("reason").count().collect()}
        valid = checked.where("reason IS NULL")
        ranked = valid.withColumn("rank", F.row_number().over(
            Window.partitionBy(event_id).orderBy("ingested_at", "source_interval_utc", "source_file", "raw_line")))
        retained = ranked.where("rank = 1")
        columns = []
        for field in typed_schema:
            if field.name == "SQLDATE":
                value = F.col("parsed_event_date")
            elif field.name == "DATEADDED":
                value = F.col("ingested_at")
            elif isinstance(field.dataType, T.StringType):
                value = F.when(F.length(F.trim(F.col(field.name))) > 0, F.col(field.name))
            else:
                value = F.expr(f"try_cast(`{field.name}` AS {field.dataType.simpleString()})")
                if isinstance(field.dataType, T.DoubleType):
                    value = F.when(~F.isnan(value) & (F.abs(value) != float("inf")), value)
            columns.append(value.alias(field.name))
        silver = retained.select(*columns, "source_file", "source_interval_utc")
        duplicates = ranked.where("rank > 1").count()
        conflicts = (valid.groupBy(event_id.alias("id")).agg(F.countDistinct("raw_line").alias("versions"))
                     .where("versions > 1").count())
        with TemporaryDirectory(prefix="silver-pilot-", dir=PROJECT / "data") as folder:
            stage = Path(folder)
            silver.write.parquet(file_uri(stage / "silver"))
            quarantine.write.parquet(file_uri(stage / "quarantine"))
            read_back = spark.read.parquet(file_uri(stage / "silver"))
            counts = read_back.agg(
                F.count("*").alias("rows"), F.countDistinct("GLOBALEVENTID").alias("unique_ids"),
                F.count_if(F.col("SQLDATE").isNull()).alias("unparseable_reported_event_dates"),
                F.count_if(F.col("ActionGeo_CountryCode").isNull()).alias("missing_action_country"),
                F.count_if(F.col("AvgTone").isNull()).alias("missing_tone"),
            ).first().asDict()
            rejected = spark.read.parquet(file_uri(stage / "quarantine")).count()
            if (counts["rows"] != counts["unique_ids"] or rejected != sum(reasons.values())
                    or total != counts["rows"] + rejected + duplicates):
                raise ValueError("Parquet row accounting failed")
            fingerprint = hashlib.sha256()
            for row in read_back.select("GLOBALEVENTID").orderBy("GLOBALEVENTID").toLocalIterator():
                fingerprint.update(f"{row.GLOBALEVENTID}\n".encode())
            silver_path = PROJECT / "data/silver" / f"date={DAY}"
            quarantine_path = PROJECT / "data/quarantine" / f"date={DAY}"
            published = {
                "silver": publish_partition(spark, stage / "silver", silver_path),
                "quarantine": publish_partition(spark, stage / "quarantine", quarantine_path),
            }
            report = {"utc_day": DAY, "input_files": len(paths), "input_rows": total,
                      "quarantine_rows": rejected, "quarantine_reasons": reasons,
                      "duplicate_rows_removed": duplicates, "conflicting_event_ids": conflicts,
                      "deduplication_rule": "Earliest DATEADDED, then source interval, filename and raw line",
                      **counts, "sorted_event_ids_sha256": fingerprint.hexdigest(),
                      "silver": str(silver_path.relative_to(PROJECT)),
                      "quarantine": str(quarantine_path.relative_to(PROJECT))}
            report_path = REPORTS / f"silver_quality_{DAY}.json"
            with TemporaryDirectory(dir=REPORTS) as report_folder:
                temporary = Path(report_folder) / report_path.name
                temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                temporary.replace(report_path)
            print(json.dumps({**report, "verification": published}, indent=2))
    finally:
        checked.unpersist()


def main():
    spark = (SparkSession.builder.master("local[2]").appName("GDELT one-day Silver")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.hadoop.fs.defaultFS", "file:///").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        clean(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
