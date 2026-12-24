import json
import time
import uuid
from pathlib import Path
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

# ============================================================
# 1. Project configuration
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

SERVER = "127.0.0.1:9092"
RUN_ID = uuid.uuid4().hex
TOPIC = f"gdelt-stream-test-{RUN_ID[:8]}"
TOTAL = 100

OUTPUT = (
    ROOT / "data" / "test_streaming" / RUN_ID
)

CHECKPOINT = (
    ROOT / "checkpoints" / "test_streaming" / RUN_ID
)

IVY_CACHE = ROOT / "cache" / "ivy"

OUTPUT.parent.mkdir(parents=True, exist_ok=True)
CHECKPOINT.parent.mkdir(parents=True, exist_ok=True)

print("=" * 65)
print("KAFKA - SPARK STRUCTURED STREAMING TEST")
print("=" * 65)

# ============================================================
# 2. Create isolated Kafka test topic
# ============================================================

print("\n[1] CREATING STREAMING TEST TOPIC")

admin = AdminClient({
    "bootstrap.servers": SERVER
})

future = admin.create_topics(
    [
        NewTopic(
            TOPIC,
            num_partitions=2,
            replication_factor=1,
            config={
                "retention.ms": "86400000"
            },
        )
    ],
    request_timeout=20,
)

future[TOPIC].result(timeout=25)

print("[OK] Topic created:", TOPIC)

# ============================================================
# 3. Generate synthetic event records
# ============================================================

print("\n[2] GENERATING SYNTHETIC NEWS EVENTS")

countries = [
    "Pakistan",
    "USA",
    "China",
    "Germany",
    "Japan",
]

categories = [
    "Economic",
    "Political",
    "Health",
    "Environmental",
    "Technology",
]

events = []

for i in range(TOTAL):

    event = {
        "event_id": i + 1,
        "run_id": RUN_ID,
        "country": countries[i % 5],
        "event_category": categories[i % 5],
        "media_tone": float((i % 21) - 10),
        "number_of_mentions": (i % 50) + 1,
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": "SYNTHETIC_TEST_DATA",
    }

    events.append(event)

print("Generated records:", len(events))

# ============================================================
# 4. Publish events to Kafka
# ============================================================

print("\n[3] PUBLISHING EVENTS TO KAFKA")

producer = Producer({
    "bootstrap.servers": SERVER,
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 15000,
})

delivery = {"success": 0, "failed": 0}


def delivery_callback(error, message):
    if error is None:
        delivery["success"] += 1
    else:
        delivery["failed"] += 1
        print("Delivery error:", error)


for event in events:

    producer.produce(
        TOPIC,
        key=str(event["event_id"]),
        value=json.dumps(event),
        callback=delivery_callback,
    )

    producer.poll(0)

pending = producer.flush(30)

assert pending == 0
assert delivery["success"] == TOTAL
assert delivery["failed"] == 0

print("Published records:", delivery["success"])
print("Failed deliveries:", delivery["failed"])

# ============================================================
# 5. Initialize Apache Spark with Kafka connector
# ============================================================

print("\n[4] INITIALIZING SPARK WITH KAFKA CONNECTOR")

connector = (
    "org.apache.spark:"
    "spark-sql-kafka-0-10_2.13:4.0.4"
)

spark = (
    SparkSession.builder
    .appName("GDELT_Streaming_Integration_Test")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "2")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.packages", connector)
    .config("spark.jars.ivy", str(IVY_CACHE))
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

query = None

try:
    print("Spark version:", spark.version)
    print("Spark master:", spark.sparkContext.master)

    # ========================================================
    # 6. Define JSON schema
    # ========================================================

    print("\n[5] DEFINING EVENT SCHEMA")

    schema = StructType([
        StructField("event_id", IntegerType()),
        StructField("run_id", StringType()),
        StructField("country", StringType()),
        StructField("event_category", StringType()),
        StructField("media_tone", DoubleType()),
        StructField("number_of_mentions", IntegerType()),
        StructField("event_timestamp", StringType()),
        StructField("source", StringType()),
    ])

    # ========================================================
    # 7. Read Kafka stream
    # ========================================================

    print("\n[6] CONNECTING SPARK TO KAFKA")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", SERVER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .option("failOnDataLoss", "true")
        .load()
    )

    assert raw_stream.isStreaming

    print("[OK] Kafka streaming source connected.")

    raw_stream.printSchema()

    # ========================================================
    # 8. Parse JSON and transform events
    # ========================================================

    print("\n[7] PARSING AND TRANSFORMING EVENTS")

    clean_stream = (
        raw_stream
        .select(
            F.from_json(
                F.col("value").cast("string"),
                schema,
            ).alias("event"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select(
            "event.*",
            "kafka_partition",
            "kafka_offset",
        )
        .filter(F.col("run_id") == RUN_ID)
        .filter(F.col("event_id").isNotNull())
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_timestamp"),
        )
        .withColumn(
            "processing_timestamp",
            F.current_timestamp(),
        )
        .withColumn(
            "tone_category",
            F.when(
                F.col("media_tone") < 0,
                "Negative",
            ).when(
                F.col("media_tone") > 0,
                "Positive",
            ).otherwise("Neutral"),
        )
    )

    clean_stream.printSchema()

    # ========================================================
    # 9. Write streaming records to Parquet
    # ========================================================

    print("\n[8] WRITING STREAM TO PARQUET")

    start = time.perf_counter()

    query = (
        clean_stream.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", OUTPUT.as_uri())
        .option(
            "checkpointLocation",
            CHECKPOINT.as_uri(),
        )
        .option("compression", "snappy")
        .trigger(availableNow=True)
        .start()
    )

    finished = query.awaitTermination(180)

    if not finished:
        query.stop()
        raise TimeoutError(
            "Streaming query did not finish within 180 seconds."
        )

    elapsed = time.perf_counter() - start

    if query.exception() is not None:
        raise RuntimeError(str(query.exception()))

    print("[OK] Streaming query completed.")

    # ========================================================
    # 10. Read and validate Parquet output
    # ========================================================

    print("\n[9] VERIFYING PARQUET OUTPUT")

    result = spark.read.parquet(OUTPUT.as_uri())

    total = result.count()

    unique = (
        result.select("event_id")
        .distinct()
        .count()
    )

    null_timestamps = (
        result.filter(
            F.col("event_timestamp").isNull()
        ).count()
    )

    actual_ids = {
        row.event_id
        for row in result.select("event_id").collect()
    }

    expected_ids = set(range(1, TOTAL + 1))

    duplicates = total - unique

    assert total == TOTAL
    assert unique == TOTAL
    assert actual_ids == expected_ids
    assert duplicates == 0
    assert null_timestamps == 0

    print("Expected records:", TOTAL)
    print("Processed records:", total)
    print("Unique records:", unique)
    print("Duplicate records:", duplicates)
    print("Null timestamps:", null_timestamps)

    # ========================================================
    # 11. Verify statistical aggregations
    # ========================================================

    print("\n[10] COUNTRY-LEVEL EVENT ANALYSIS")

    result.groupBy("country").agg(
        F.count("*").alias("event_count"),
        F.round(
            F.mean("media_tone"), 2
        ).alias("average_tone"),
        F.sum("number_of_mentions").alias(
            "total_mentions"
        ),
    ).orderBy("country").show()

    print("\n[11] MEDIA TONE DISTRIBUTION")

    result.groupBy(
        "tone_category"
    ).count().orderBy(
        "tone_category"
    ).show()

    print("\n[12] SAMPLE PROCESSED EVENTS")

    result.select(
        "event_id",
        "country",
        "event_category",
        "media_tone",
        "tone_category",
    ).orderBy("event_id").show(10)

    # ========================================================
    # 12. Save verification report
    # ========================================================

    parquet_files = list(
        OUTPUT.rglob("*.parquet")
    )

    storage_bytes = sum(
        file.stat().st_size
        for file in parquet_files
    )

    report = {
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "test_status": "PASSED",
        "spark_version": spark.version,
        "kafka_topic": TOPIC,
        "run_id": RUN_ID,
        "generated_records": TOTAL,
        "published_records": delivery["success"],
        "processed_records": total,
        "unique_records": unique,
        "duplicate_records": duplicates,
        "null_timestamps": null_timestamps,
        "processing_time_seconds": elapsed,
        "test_rate_records_per_second": total / elapsed,
        "parquet_files": len(parquet_files),
        "parquet_storage_bytes": storage_bytes,
        "output_directory": str(OUTPUT),
        "checkpoint_directory": str(CHECKPOINT),
    }

    report_path = (
        ROOT / "reports"
        / "streaming_verification_report.json"
    )

    report_path.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8",
    )

    print("\n[13] PERFORMANCE SUMMARY")

    print(
        "Processing time:",
        round(elapsed, 2),
        "seconds",
    )

    print(
        "Parquet files:",
        len(parquet_files),
    )

    print("Report saved:", report_path)

    print("\n" + "=" * 65)
    print("SUCCESS: KAFKA SPARK STREAMING VERIFIED")
    print("=" * 65)

finally:
    if query is not None and query.isActive:
        query.stop()

    spark.stop()
