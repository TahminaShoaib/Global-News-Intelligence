import hashlib
import json
import re
import shutil
import sys
import time
import zipfile

from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import requests

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

from gdelt_schema import GDELT_COLUMNS, CORE_COLUMNS


# ============================================================
# 1. Configuration
# ============================================================

ROOT = Path(__file__).resolve().parents[2]

MANIFEST_URL = (
    "https://data.gdeltproject.org/"
    "gdeltv2/lastupdate.txt"
)

HOST = "data.gdeltproject.org"

ARCHIVES = ROOT / "data/bronze/events/archives"
EXTRACTED = ROOT / "data/bronze/events/extracted"
METADATA = ROOT / "data/bronze/metadata"
QUARANTINE = ROOT / "data/quarantine"
REPORTS = ROOT / "reports"

MAX_ARCHIVE_BYTES = 100 * 1024**2
MAX_EXTRACTED_BYTES = 500 * 1024**2

REPORT_PATH = (
    REPORTS / "first_gdelt_acquisition_report.json"
)

report = {
    "project": "Global News Intelligence",
    "phase": "2",
    "step": "2.4",
    "started_at_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "status": "IN_PROGRESS",
}

spark = None

print("=" * 70)
print("FIRST REAL GDELT EVENTS DATASET")
print("=" * 70)


# ============================================================
# 2. Configure HTTP session
# ============================================================

session = requests.Session()

session.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[
                429, 500, 502, 503, 504
            ],
            allowed_methods=["GET", "HEAD"],
        )
    ),
)

session.headers.update({
    "User-Agent": "University-GDELT-Project/1.0",
    "Accept-Encoding": "identity",
})


def calculate_md5(path):
    """Calculate the source archive checksum."""

    digest = hashlib.md5()

    with path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024), b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


try:

    # ========================================================
    # 3. Retrieve latest manifest
    # ========================================================

    print("\n[1] RETRIEVING LATEST GDELT MANIFEST")

    response = session.get(
        MANIFEST_URL,
        timeout=(15, 30),
    )

    response.raise_for_status()

    manifest = response.text.strip()

    candidates = []

    for line in manifest.splitlines():

        size, checksum, url = line.split()

        parsed = urlparse(url)

        if not parsed.path.lower().endswith(
            ".export.csv.zip"
        ):
            continue

        if (
            parsed.hostname != HOST
            or parsed.scheme not in ("http", "https")
            or not parsed.path.startswith("/gdeltv2/")
        ):
            raise ValueError("Unexpected source URL")

        filename = parsed.path.split("/")[-1]

        if not re.fullmatch(
            r"\d{14}\.export\.CSV\.zip",
            filename,
            flags=re.IGNORECASE,
        ):
            raise ValueError("Unexpected filename")

        if not re.fullmatch(
            r"[a-fA-F0-9]{32}", checksum
        ):
            raise ValueError("Invalid checksum")

        candidates.append({
            "filename": filename,
            "size_bytes": int(size),
            "md5": checksum.lower(),
            "url": parsed._replace(
                scheme="https"
            ).geturl(),
        })

    if len(candidates) != 1:
        raise ValueError(
            "Expected exactly one Events archive"
        )

    source = candidates[0]

    if not (
        0 < source["size_bytes"] <= MAX_ARCHIVE_BYTES
    ):
        raise ValueError(
            "Archive exceeds configured size limit"
        )

    report["source"] = source

    print("Filename:", source["filename"])
    print("Source URL:", source["url"])
    print("Expected bytes:", source["size_bytes"])
    print("Expected MD5:", source["md5"])

    batch_id = source["filename"].split(".")[0]

    batch_time = datetime.strptime(
        batch_id,
        "%Y%m%d%H%M%S",
    ).replace(tzinfo=timezone.utc)

    report["batch_timestamp_utc"] = (
        batch_time.isoformat()
    )

    manifest_path = (
        METADATA / f"{batch_id}_manifest.txt"
    )

    manifest_path.write_text(
        manifest + "\n",
        encoding="utf-8",
    )

    # ========================================================
    # 4. Download original ZIP archive
    # ========================================================

    print("\n[2] DOWNLOADING EVENTS ARCHIVE")

    archive_path = ARCHIVES / source["filename"]

    part_path = archive_path.with_suffix(".zip.part")

    start = time.perf_counter()

    if (
        archive_path.exists()
        and archive_path.stat().st_size
            == source["size_bytes"]
        and calculate_md5(archive_path)
            == source["md5"]
    ):

        print("[OK] Verified archive already exists.")

        report["download_reused"] = True

    else:

        report["download_reused"] = False

        received_bytes = 0

        digest = hashlib.md5()

        with session.get(
            source["url"],
            stream=True,
            timeout=(15, 60),
        ) as download:

            download.raise_for_status()

            with part_path.open("wb") as output:

                for chunk in download.iter_content(
                    chunk_size=1024 * 1024
                ):

                    if not chunk:
                        continue

                    received_bytes += len(chunk)

                    if received_bytes > source["size_bytes"]:
                        raise ValueError(
                            "Unexpected download size"
                        )

                    output.write(chunk)

                    digest.update(chunk)

        if received_bytes != source["size_bytes"]:
            raise ValueError("Download size mismatch")

        if digest.hexdigest() != source["md5"]:
            raise ValueError("MD5 checksum mismatch")

        part_path.replace(archive_path)

    download_seconds = time.perf_counter() - start

    print("[PASS] Archive available.")
    print("Local archive:", archive_path)
    print("Elapsed seconds:", round(download_seconds, 3))

    report["archive_path"] = str(archive_path)
    report["download_elapsed_seconds"] = (
        download_seconds
    )

    # ========================================================
    # 5. Verify archive integrity
    # ========================================================

    print("\n[3] VERIFYING FILE INTEGRITY")

    actual_size = archive_path.stat().st_size

    actual_md5 = calculate_md5(archive_path)

    assert actual_size == source["size_bytes"]
    assert actual_md5 == source["md5"]
    assert zipfile.is_zipfile(archive_path)

    print("[PASS] File size matches manifest.")
    print("[PASS] MD5 checksum matches manifest.")
    print("[PASS] ZIP format verified.")

    report["integrity"] = {
        "size_verified": True,
        "md5_verified": True,
        "zip_format_verified": True,
        "archive_size_bytes": actual_size,
    }

    # ========================================================
    # 6. Extract original tab-separated file
    # ========================================================

    print("\n[4] EXTRACTING EVENTS DATA")

    with zipfile.ZipFile(archive_path) as archive:

        members = [
            item for item in archive.infolist()
            if not item.is_dir()
        ]

        if len(members) != 1:
            raise ValueError(
                "Unexpected ZIP archive structure"
            )

        member = members[0]

        if member.file_size > MAX_EXTRACTED_BYTES:
            raise ValueError(
                "Extracted file exceeds size limit"
            )

        expected_member = (
            source["filename"][:-4]
        )

        if member.filename != expected_member:
            raise ValueError(
                f"Unexpected ZIP member: {member.filename}"
            )

        if archive.testzip() is not None:
            raise ValueError("ZIP CRC integrity failure")

        extracted_path = (
            EXTRACTED / expected_member
        )

        temporary_path = extracted_path.with_suffix(
            ".CSV.part"
        )

        with archive.open(member) as input_file:
            with temporary_path.open("wb") as output:

                shutil.copyfileobj(
                    input_file,
                    output,
                    length=1024 * 1024,
                )

        if (
            temporary_path.stat().st_size
            != member.file_size
        ):
            raise ValueError("Extraction size mismatch")

        temporary_path.replace(extracted_path)

    print("[PASS] ZIP CRC integrity verified.")
    print("Extracted file:", extracted_path)
    print(
        "Extracted size:",
        extracted_path.stat().st_size,
        "bytes",
    )

    report["integrity"]["crc_verified"] = True

    report["extracted_path"] = str(extracted_path)

    report["extracted_size_bytes"] = (
        extracted_path.stat().st_size
    )

    # ========================================================
    # 7. Validate raw record structure
    # ========================================================

    print("\n[5] VALIDATING 61-COLUMN STRUCTURE")

    total_records = 0
    valid_records = 0
    malformed_records = 0

    validated_path = (
        EXTRACTED / f"{batch_id}.validated.tsv"
    )

    quarantine_path = (
        QUARANTINE / f"{batch_id}.malformed.tsv"
    )

    with extracted_path.open(
        "rb"
    ) as raw_file, validated_path.open(
        "wb"
    ) as valid_file, quarantine_path.open(
        "wb"
    ) as invalid_file:

        for line in raw_file:

            total_records += 1

            raw_record = line.rstrip(b"\r\n")

            field_count = (
                raw_record.count(b"\t") + 1
            )

            if field_count == 61:

                valid_records += 1

                valid_file.write(raw_record + b"\n")

            else:

                malformed_records += 1

                invalid_file.write(raw_record + b"\n")

    if valid_records == 0:
        raise ValueError("No valid event records found")

    print("Total raw records:", total_records)
    print("Valid 61-field records:", valid_records)
    print("Malformed records:", malformed_records)

    report["structural_validation"] = {
        "total_records": total_records,
        "valid_records": valid_records,
        "malformed_records": malformed_records,
        "expected_columns": 61,
        "validated_file": str(validated_path),
        "quarantine_file": str(quarantine_path),
    }

    # ========================================================
    # 8. Load data into Pandas
    # ========================================================

    print("\n[6] LOADING DATA INTO PANDAS")

    df = pd.read_csv(
        validated_path,
        sep="\t",
        header=None,
        names=GDELT_COLUMNS,
        dtype="string",
        quoting=3,
        keep_default_na=False,
        encoding="utf-8",
    )

    assert df.shape[1] == 61
    assert len(df) == valid_records

    # Standardize blank fields as missing in memory.
    df = df.replace("", pd.NA)

    print("DataFrame shape:", df.shape)
    print("Number of rows:", len(df))
    print("Number of columns:", len(df.columns))

    print("\nFIRST FIVE REAL EVENT RECORDS")

    display_columns = [
        "GLOBALEVENTID",
        "SQLDATE",
        "Actor1Name",
        "Actor2Name",
        "EventRootCode",
        "QuadClass",
        "GoldsteinScale",
        "AvgTone",
        "ActionGeo_CountryCode",
    ]

    print(
        df[display_columns]
        .head(5)
        .to_string(index=False)
    )

    report["pandas_shape"] = [
        int(df.shape[0]),
        int(df.shape[1]),
    ]

    # ========================================================
    # 9. Preliminary statistical analysis
    # ========================================================

    print("\n[7] PRELIMINARY DATA QUALITY")

    missing = (
        df.isna().sum()
        .sort_values(ascending=False)
    )

    duplicate_ids = int(
        df["GLOBALEVENTID"]
        .dropna()
        .duplicated()
        .sum()
    )

    print("Duplicate event IDs:", duplicate_ids)

    print("\nTOP 10 VARIABLES WITH MISSING VALUES")

    print(missing.head(10).to_string())

    print("\nTOP 10 ACTION COUNTRIES")

    country_counts = (
        df["ActionGeo_CountryCode"]
        .value_counts()
        .head(10)
    )

    print(country_counts.to_string())

    print("\nQUADCLASS DISTRIBUTION")

    quad_counts = (
        df["QuadClass"]
        .value_counts()
        .sort_index()
    )

    print(quad_counts.to_string())

    numerical_columns = [
        "GoldsteinScale",
        "NumMentions",
        "NumSources",
        "NumArticles",
        "AvgTone",
    ]

    numeric_df = df[numerical_columns].apply(
        pd.to_numeric,
        errors="coerce",
    )

    descriptive = numeric_df.describe()

    print("\nDESCRIPTIVE STATISTICS")

    print(descriptive.round(3).to_string())

    report["preliminary_quality"] = {
        "duplicate_event_ids": duplicate_ids,
        "missing_counts": {
            str(key): int(value)
            for key, value in missing.items()
        },
        "top_action_countries": {
            str(key): int(value)
            for key, value in country_counts.items()
        },
        "quadclass_distribution": {
            str(key): int(value)
            for key, value in quad_counts.items()
        },
    }

    descriptive.to_csv(
        REPORTS /
        f"{batch_id}_descriptive_statistics.csv"
    )

    # ========================================================
    # 10. Initialize PySpark
    # ========================================================

    print("\n[8] INITIALIZING APACHE SPARK")

    spark = (
        SparkSession.builder
        .appName("GDELT_First_Real_Dataset")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            "spark.driver.bindAddress",
            "127.0.0.1",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("Spark version:", spark.version)

    # ========================================================
    # 11. Load all 61 variables into Spark
    # ========================================================

    print("\n[9] LOADING ACTUAL DATA INTO PYSPARK")

    schema = StructType([
        StructField(column, StringType(), True)
        for column in GDELT_COLUMNS
    ])

    spark_df = (
        spark.read
        .option("header", "false")
        .option("sep", "\t")
        .option("quote", "")
        .option("mode", "FAILFAST")
        .schema(schema)
        .csv(validated_path.as_uri())
    )

    spark_count = spark_df.count()

    assert len(spark_df.columns) == 61
    assert spark_count == valid_records

    print("[PASS] PySpark dataset loaded.")
    print("Spark rows:", spark_count)
    print("Spark columns:", len(spark_df.columns))

    spark_df.select(
        *display_columns
    ).show(5, truncate=20)

    # ========================================================
    # 12. Perform first distributed aggregation
    # ========================================================

    print("\n[10] SPARK COUNTRY-LEVEL ANALYSIS")

    country_summary = (
        spark_df
        .filter(
            F.col(
                "ActionGeo_CountryCode"
            ).isNotNull()
        )
        .groupBy("ActionGeo_CountryCode")
        .agg(
            F.count("*").alias("event_count"),
            F.round(
                F.avg(
                    F.expr(
                        "try_cast(AvgTone AS DOUBLE)"
                    )
                ),
                3,
            ).alias("average_tone"),
        )
        .orderBy(F.desc("event_count"))
    )

    country_summary.show(10)

    report["spark_validation"] = {
        "spark_version": spark.version,
        "spark_rows": spark_count,
        "spark_columns": len(spark_df.columns),
        "pandas_spark_counts_match": True,
    }

    # ========================================================
    # 13. Save sample and dataset metadata
    # ========================================================

    print("\n[11] SAVING DATASET SAMPLE")

    sample_path = (
        REPORTS / f"{batch_id}_sample_100.csv"
    )

    df[CORE_COLUMNS].head(100).to_csv(
        sample_path,
        index=False,
        encoding="utf-8-sig",
    )

    report["sample_path"] = str(sample_path)

    metadata_path = (
        METADATA /
        f"{batch_id}_acquisition_metadata.json"
    )

    metadata_path.write_text(
        json.dumps({
            "source": source,
            "batch_timestamp_utc":
                batch_time.isoformat(),
            "archive_path": str(archive_path),
            "extracted_path": str(extracted_path),
            "validated_path": str(validated_path),
            "records": valid_records,
            "columns": 61,
        }, indent=4),
        encoding="utf-8",
    )

    report["metadata_path"] = str(metadata_path)

    report["status"] = "PASSED"

    print("\n" + "=" * 70)
    print("FIRST DATASET ACQUISITION SUMMARY")
    print("=" * 70)

    print("Batch ID:", batch_id)
    print("Raw records:", total_records)
    print("Valid records:", valid_records)
    print("Malformed records:", malformed_records)
    print("Variables:", len(GDELT_COLUMNS))
    print("Pandas rows:", len(df))
    print("PySpark rows:", spark_count)
    print("MD5 verification: PASSED")
    print("ZIP verification: PASSED")
    print("Schema verification: PASSED")

    print("\nSUCCESS: FIRST REAL GDELT DATASET ACQUIRED")

except Exception as error:

    report["status"] = "FAILED"

    report["error_type"] = type(error).__name__
    report["error_message"] = str(error)

    print("\n[FAIL]", type(error).__name__)
    print("Error:", error)

finally:

    if spark is not None:
        spark.stop()

    session.close()

    report["completed_at_utc"] = datetime.now(
        timezone.utc
    ).isoformat()

    REPORT_PATH.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8",
    )

    print("\nAcquisition report:", REPORT_PATH)

if report["status"] != "PASSED":
    sys.exit(1)
