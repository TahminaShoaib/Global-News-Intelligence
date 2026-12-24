import json
import re
import sys
import time
import socket

from pathlib import Path
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ============================================================
# 1. Project configuration
# ============================================================

ROOT = Path(__file__).resolve().parents[2]

MANIFEST_URL = (
    "https://data.gdeltproject.org/"
    "gdeltv2/lastupdate.txt"
)

HOST = "data.gdeltproject.org"

REPORTS = ROOT / "reports"
METADATA = ROOT / "data" / "bronze" / "metadata"

REPORTS.mkdir(parents=True, exist_ok=True)
METADATA.mkdir(parents=True, exist_ok=True)

REPORT_PATH = (
    REPORTS / "gdelt_connectivity_report.json"
)

report = {
    "project": (
        "Real-Time Global News and Event "
        "Intelligence System"
    ),
    "phase": "Phase 2",
    "step": "2.3",
    "test_timestamp_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "manifest_url": MANIFEST_URL,
    "test_status": "IN_PROGRESS"
}

print("=" * 70)
print("GDELT 2.0 LIVE CONNECTIVITY TEST")
print("=" * 70)


# ============================================================
# 2. Configure HTTP session
# ============================================================

session = requests.Session()

retry_strategy = Retry(
    total=3,
    connect=3,
    read=3,
    backoff_factor=1,
    status_forcelist=[
        429, 500, 502, 503, 504
    ],
    allowed_methods=["GET", "HEAD"],
    respect_retry_after_header=True
)

adapter = HTTPAdapter(
    max_retries=retry_strategy
)

session.mount("https://", adapter)

session.headers.update({
    "User-Agent":
        "University-GDELT-Research-Project/1.0",
    "Accept-Encoding": "identity"
})


try:

    # ========================================================
    # 3. DNS connectivity
    # ========================================================

    print("\n[1] TESTING DNS CONNECTIVITY")

    ip_addresses = sorted({
        item[4][0]
        for item in socket.getaddrinfo(
            HOST, 443
        )
    })

    print("Host:", HOST)

    for address in ip_addresses:
        print("Resolved IP:", address)

    report["dns_addresses"] = ip_addresses

    print("[PASS] DNS resolution successful.")

    # ========================================================
    # 4. Retrieve latest GDELT manifest
    # ========================================================

    print("\n[2] CONNECTING TO GDELT LIVE FEED")

    start = time.perf_counter()

    response = session.get(
        MANIFEST_URL,
        timeout=(15, 30)
    )

    elapsed = time.perf_counter() - start

    response.raise_for_status()

    manifest_text = response.text.strip()

    if not manifest_text:
        raise ValueError(
            "GDELT manifest is empty."
        )

    print("HTTP status:", response.status_code)
    print(
        "Response time:",
        round(elapsed, 3),
        "seconds"
    )

    print("[PASS] GDELT manifest retrieved.")

    report["http_status"] = response.status_code
    report["manifest_response_seconds"] = elapsed

    # ========================================================
    # 5. Save raw manifest
    # ========================================================

    print("\n[3] SAVING RAW MANIFEST")

    manifest_path = (
        METADATA / "latest_update_manifest.txt"
    )

    manifest_path.write_text(
        manifest_text + "\n",
        encoding="utf-8"
    )

    print("Saved:", manifest_path)

    print("\nRAW GDELT MANIFEST")
    print("-" * 70)
    print(manifest_text)
    print("-" * 70)

    # ========================================================
    # 6. Parse GDELT manifest
    # ========================================================

    print("\n[4] PARSING MANIFEST")

    files = []

    for line in manifest_text.splitlines():

        if not line.strip():
            continue

        parts = line.strip().split()

        if len(parts) != 3:
            raise ValueError(
                f"Unexpected manifest line: {line}"
            )

        size_text, checksum, original_url = parts

        size_bytes = int(size_text)

        if size_bytes <= 0:
            raise ValueError(
                "Invalid manifest file size."
            )

        if not re.fullmatch(
            r"[a-fA-F0-9]{32}",
            checksum
        ):
            raise ValueError(
                f"Invalid MD5 checksum: {checksum}"
            )

        parsed_url = urlparse(original_url)

        if (
            parsed_url.hostname != HOST
            or parsed_url.scheme not in {
                "http", "https"
            }
            or not parsed_url.path.startswith(
                "/gdeltv2/"
            )
        ):
            raise ValueError(
                f"Unexpected URL: {original_url}"
            )

        # Prefer secure HTTPS downloads.
        download_url = parsed_url._replace(
            scheme="https"
        ).geturl()

        filename = parsed_url.path.split("/")[-1]

        lower_name = filename.lower()

        if lower_name.endswith(".export.csv.zip"):

            dataset = "Events"

        elif lower_name.endswith(".mentions.csv.zip"):

            dataset = "Mentions"

        elif lower_name.endswith(".gkg.csv.zip"):

            dataset = "Global Knowledge Graph"

        else:

            dataset = "Unknown"

        timestamp_text = filename.split(".")[0]

        timestamp = datetime.strptime(
            timestamp_text,
            "%Y%m%d%H%M%S"
        ).replace(tzinfo=timezone.utc)

        record = {
            "dataset": dataset,
            "filename": filename,
            "size_bytes": size_bytes,
            "size_kib": round(
                size_bytes / 1024, 2
            ),
            "size_mib": round(
                size_bytes / (1024 ** 2), 4
            ),
            "md5_checksum": checksum.lower(),
            "batch_timestamp_utc":
                timestamp.isoformat(),
            "original_url": original_url,
            "download_url": download_url
        }

        files.append(record)

    report["files"] = files

    print("Manifest entries:", len(files))

    expected_datasets = {
        "Events",
        "Mentions",
        "Global Knowledge Graph"
    }

    identified_datasets = {
        item["dataset"]
        for item in files
    }

    if (
        len(files) != 3
        or identified_datasets != expected_datasets
    ):
        raise ValueError(
            "Unexpected GDELT manifest structure."
        )

    print("[PASS] All three datasets identified.")

    # ========================================================
    # 7. Display dataset metadata
    # ========================================================

    print("\n[5] GDELT DATASET INVENTORY")

    for item in files:

        print("\n" + "-" * 60)

        print("Dataset:", item["dataset"])
        print("Filename:", item["filename"])
        print("Size (bytes):", item["size_bytes"])
        print("Size (KiB):", item["size_kib"])
        print("Size (MiB):", item["size_mib"])
        print("MD5:", item["md5_checksum"])
        print(
            "Batch timestamp:",
            item["batch_timestamp_utc"]
        )
        print("URL:", item["download_url"])

    # ========================================================
    # 8. Select Events dataset
    # ========================================================

    print("\n[6] SELECTING PRIMARY DATASET")

    event_file = next(
        item for item in files
        if item["dataset"] == "Events"
    )

    print("Selected dataset: GDELT Events")
    print("Filename:", event_file["filename"])
    print(
        "Compressed size:",
        event_file["size_kib"],
        "KiB"
    )

    report["selected_dataset"] = event_file

    # ========================================================
    # 9. Calculate source data freshness
    # ========================================================

    print("\n[7] CHECKING DATA FRESHNESS")

    current_time = datetime.now(timezone.utc)

    batch_time = datetime.fromisoformat(
        event_file["batch_timestamp_utc"]
    )

    freshness_minutes = (
        current_time - batch_time
    ).total_seconds() / 60

    print("Current UTC time:", current_time)
    print("Latest batch UTC:", batch_time)

    print(
        "Batch age:",
        round(freshness_minutes, 2),
        "minutes"
    )

    if freshness_minutes < -5:

        freshness_status = "CLOCK_CHECK_REQUIRED"

    elif freshness_minutes <= 30:

        freshness_status = "FRESH"

    elif freshness_minutes <= 60:

        freshness_status = "SLIGHTLY_DELAYED"

    else:

        freshness_status = "DELAYED"

    print("Freshness status:", freshness_status)

    report["freshness"] = {
        "current_time_utc":
            current_time.isoformat(),
        "batch_timestamp_utc":
            batch_time.isoformat(),
        "batch_age_minutes":
            round(freshness_minutes, 3),
        "status": freshness_status
    }

    # ========================================================
    # 10. Test Events ZIP accessibility
    # ========================================================

    print("\n[8] TESTING EVENTS FILE ACCESSIBILITY")

    probe_start = time.perf_counter()

    # Request only the first four bytes.
    # If the server ignores Range, stream=True
    # prevents loading the full file into memory.

    with session.get(
        event_file["download_url"],
        headers={"Range": "bytes=0-3"},
        stream=True,
        timeout=(15, 30)
    ) as probe:

        probe.raise_for_status()

        signature = probe.raw.read(4)

        probe_status = probe.status_code

        content_type = probe.headers.get(
            "Content-Type", "Unknown"
        )

        content_length = probe.headers.get(
            "Content-Length"
        )

        content_range = probe.headers.get(
            "Content-Range"
        )

    probe_elapsed = (
        time.perf_counter() - probe_start
    )

    valid_signatures = {
        b"PK\x03\x04",
        b"PK\x05\x06",
        b"PK\x07\x08"
    }

    if signature not in valid_signatures:

        raise ValueError(
            "The response does not have "
            "a recognised ZIP signature."
        )

    # If the server reports full archive size,
    # compare it with the manifest size.

    remote_size = None

    if content_range and "/" in content_range:

        total = content_range.rsplit("/", 1)[-1]

        if total.isdigit():
            remote_size = int(total)

    elif (
        probe_status == 200
        and content_length
        and content_length.isdigit()
    ):

        remote_size = int(content_length)

    if (
        remote_size is not None
        and remote_size != event_file["size_bytes"]
    ):

        raise ValueError(
            "Remote file size differs from "
            "the manifest size."
        )

    print("HTTP status:", probe_status)
    print("Content type:", content_type)
    print("ZIP signature:", signature.hex())

    print(
        "Probe time:",
        round(probe_elapsed, 3),
        "seconds"
    )

    print("[PASS] Events ZIP is accessible.")
    print("[PASS] ZIP signature is valid.")

    report["event_file_probe"] = {
        "status_code": probe_status,
        "content_type": content_type,
        "content_length": content_length,
        "content_range": content_range,
        "remote_size_bytes": remote_size,
        "zip_signature": signature.hex(),
        "zip_signature_valid": True,
        "response_seconds": probe_elapsed,
        "accessible": True,
        "full_checksum_verified": False
    }

    # ========================================================
    # 11. Save selected dataset metadata
    # ========================================================

    print("\n[9] SAVING SELECTED DATASET METADATA")

    selected_path = (
        METADATA / "latest_events_file.json"
    )

    selected_path.write_text(
        json.dumps(event_file, indent=4),
        encoding="utf-8"
    )

    print("Saved:", selected_path)

    # ========================================================
    # 12. Save connectivity report
    # ========================================================

    report["test_status"] = "PASSED"

    print("\n" + "=" * 70)
    print("GDELT CONNECTIVITY TEST SUMMARY")
    print("=" * 70)

    print("[PASS] DNS connectivity")
    print("[PASS] HTTPS connectivity")
    print("[PASS] Manifest retrieval")
    print("[PASS] Manifest parsing")
    print("[PASS] Dataset identification")
    print("[PASS] Checksum format validation")
    print("[PASS] Timestamp parsing")
    print("[PASS] Events ZIP accessibility")
    print("[PASS] ZIP signature validation")

    print(
        "\nData freshness:",
        freshness_status
    )

    print("\nSUCCESS: GDELT CONNECTIVITY VERIFIED")

except Exception as error:

    report["test_status"] = "FAILED"

    report["error_type"] = type(error).__name__
    report["error_message"] = str(error)

    print("\n[FAIL]", type(error).__name__)
    print("Error:", error)

finally:

    session.close()

    report["completed_at_utc"] = datetime.now(
        timezone.utc
    ).isoformat()

    REPORT_PATH.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("\nConnectivity report:", REPORT_PATH)

if report["test_status"] != "PASSED":
    sys.exit(1)
