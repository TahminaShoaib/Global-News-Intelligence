import os
import sys
import json
import shutil
import platform
import subprocess
import importlib
import importlib.metadata
from pathlib import Path
from datetime import datetime, timezone

import psutil
import numpy as np
import pyarrow.parquet as pq

from confluent_kafka.admin import AdminClient
from sklearn.ensemble import IsolationForest

ROOT = Path(__file__).resolve().parents[1]

REPORTS = ROOT / "reports"

REPORTS.mkdir(parents=True, exist_ok=True)

results = []
details = {}

print("=" * 70)
print("GLOBAL NEWS INTELLIGENCE")
print("FINAL ENVIRONMENT VALIDATION")
print("=" * 70)


# ============================================================
# Validation helper
# ============================================================

def check(name, function):
    try:
        result = function()

        details[name] = result

        results.append({
            "component": name,
            "status": "PASSED",
            "details": result
        })

        print(f"[PASS] {name}")

    except Exception as error:

        results.append({
            "component": name,
            "status": "FAILED",
            "error": str(error)
        })

        print(f"[FAIL] {name}: {error}")


# ============================================================
# 1. Python environment
# ============================================================

def verify_python():

    assert sys.version_info[:2] == (3, 12)
    assert sys.prefix != sys.base_prefix

    assert Path(sys.prefix).resolve() == (
        ROOT / ".venv"
    ).resolve()

    return {
        "version": sys.version.split()[0],
        "executable": sys.executable,
        "isolated": True
    }


# ============================================================
# 2. Java environment
# ============================================================

def verify_java():

    java_home = Path(os.environ["JAVA_HOME"])

    java_exe = java_home / "bin" / "java.exe"
    javac_exe = java_home / "bin" / "javac.exe"

    runtime = subprocess.run(
        [str(java_exe), "-version"],
        capture_output=True,
        text=True,
        check=True,
        timeout=30
    )

    compiler = subprocess.run(
        [str(javac_exe), "-version"],
        capture_output=True,
        text=True,
        check=True,
        timeout=30
    )

    runtime_version = (
        runtime.stdout + runtime.stderr
    ).strip()

    compiler_version = (
        compiler.stdout + compiler.stderr
    ).strip()

    assert 'version "17.' in runtime_version
    assert "javac 17." in compiler_version

    return {
        "java_home": str(java_home),
        "runtime": runtime_version,
        "compiler": compiler_version
    }


# ============================================================
# 3. Apache Spark
# ============================================================

def verify_spark():

    import pyspark

    assert pyspark.__version__ == "4.0.4"

    return {
        "version": pyspark.__version__,
        "location": pyspark.__file__
    }


# ============================================================
# 4. Apache Kafka
# ============================================================

def verify_kafka():

    admin = AdminClient({
        "bootstrap.servers": "127.0.0.1:9092"
    })

    metadata = admin.list_topics(timeout=15)

    assert len(metadata.brokers) >= 1

    required_topics = [
        "gdelt-events",
        "gdelt-events-test"
    ]

    topics = {}

    for name in required_topics:

        assert name in metadata.topics

        topic = metadata.topics[name]

        assert topic.error is None
        assert len(topic.partitions) == 2

        topics[name] = len(topic.partitions)

    return {
        "bootstrap_server": "127.0.0.1:9092",
        "brokers": len(metadata.brokers),
        "topics": topics
    }


# ============================================================
# 5. Essential libraries
# ============================================================

def verify_libraries():

    packages = {
        "numpy": "numpy",
        "pandas": "pandas",
        "pyarrow": "pyarrow",
        "scipy": "scipy",
        "statsmodels": "statsmodels",
        "scikit-learn": "sklearn",
        "confluent-kafka": "confluent_kafka",
        "requests": "requests",
        "matplotlib": "matplotlib",
        "seaborn": "seaborn",
        "plotly": "plotly",
        "streamlit": "streamlit",
        "jupyterlab": "jupyterlab",
        "ipykernel": "ipykernel",
        "psutil": "psutil",
        "pycountry": "pycountry"
    }

    versions = {}

    for package, module in packages.items():

        importlib.import_module(module)

        versions[package] = (
            importlib.metadata.version(package)
        )

    return versions


# ============================================================
# 6. Kafka experimental report
# ============================================================

def verify_kafka_report():

    path = REPORTS / "kafka_verification_report.json"

    report = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    assert report["test_status"] == "PASSED"
    assert report["generated_records"] == 100
    assert report["published_records"] == 100
    assert report["received_records"] == 100
    assert report["missing_records"] == 0
    assert report["observed_duplicates"] == 0
    assert report["delivery_rate_percent"] == 100

    return report


# ============================================================
# 7. Spark streaming experimental report
# ============================================================

def verify_streaming_report():

    path = REPORTS / "streaming_verification_report.json"

    report = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    assert report["test_status"] == "PASSED"
    assert report["generated_records"] == 100
    assert report["processed_records"] == 100
    assert report["unique_records"] == 100
    assert report["duplicate_records"] == 0
    assert report["null_timestamps"] == 0

    return report


# ============================================================
# 8. Apache Parquet storage
# ============================================================

def verify_parquet():

    report = verify_streaming_report()

    output = Path(
        report["output_directory"]
    ).resolve()

    assert output.is_relative_to(
        (ROOT / "data" / "test_streaming").resolve()
    )

    files = list(output.rglob("*.parquet"))

    assert len(files) > 0

    records = 0
    storage_bytes = 0
    event_ids = []

    for file in files:

        parquet = pq.ParquetFile(file)

        records += parquet.metadata.num_rows
        storage_bytes += file.stat().st_size

        table = parquet.read(
            columns=["event_id"]
        )

        event_ids.extend(
            table["event_id"].to_pylist()
        )

    assert records == 100
    assert sorted(event_ids) == list(range(1, 101))

    schema = pq.ParquetFile(
        files[0]
    ).schema_arrow

    return {
        "parquet_files": len(files),
        "total_records": records,
        "storage_bytes": storage_bytes,
        "columns": schema.names,
        "schema": str(schema)
    }


# ============================================================
# 9. Streaming checkpoints
# ============================================================

def verify_checkpoints():

    report = verify_streaming_report()

    checkpoint = Path(
        report["checkpoint_directory"]
    )

    assert checkpoint.is_dir()
    assert (checkpoint / "offsets").exists()
    assert (checkpoint / "commits").exists()

    return {
        "checkpoint_directory": str(checkpoint),
        "offsets_available": True,
        "commits_available": True
    }


# ============================================================
# 10. Machine learning
# ============================================================

def verify_machine_learning():

    rng = np.random.default_rng(42)

    normal_data = rng.normal(
        loc=0,
        scale=1,
        size=(200, 2)
    )

    synthetic_anomalies = np.array([
        [15, 15],
        [-15, -15],
        [20, -20],
        [-20, 20]
    ])

    model = IsolationForest(
        n_estimators=50,
        contamination=0.02,
        random_state=42,
        n_jobs=1
    )

    model.fit(normal_data)

    predictions = model.predict(
        synthetic_anomalies
    )

    detected = int(
        np.sum(predictions == -1)
    )

    assert detected == 4

    return {
        "algorithm": "Isolation Forest",
        "training_records": 200,
        "synthetic_anomalies": 4,
        "anomalies_detected": detected
    }


# ============================================================
# 11. Jupyter kernel
# ============================================================

def verify_jupyter():

    from jupyter_client.kernelspec import KernelSpecManager

    manager = KernelSpecManager()

    kernel = manager.get_kernel_spec(
        "global_news_intelligence"
    )

    assert Path(kernel.argv[0]).resolve() == (
        ROOT / ".venv" / "Scripts" / "python.exe"
    ).resolve()

    return {
        "kernel": kernel.display_name,
        "python": kernel.argv[0],
        "jupyterlab_version":
            importlib.metadata.version("jupyterlab")
    }


# ============================================================
# 12. Streamlit dashboard environment
# ============================================================

def verify_streamlit():

    import streamlit

    return {
        "version": streamlit.__version__,
        "installed": True
    }


# ============================================================
# 13. Project workspace
# ============================================================

def verify_workspace():

    required = [
        "config",
        "tools",
        "cache",
        "data/bronze",
        "data/silver",
        "data/gold",
        "notebooks",
        "src/ingestion",
        "src/preprocessing",
        "src/streaming",
        "src/analytics",
        "src/models",
        "dashboard",
        "models",
        "checkpoints",
        "logs",
        "tests",
        "reports",
        "presentation",
        "activate_project.ps1",
        "start_jupyter.ps1",
        "start_kafka.ps1",
        "requirements.txt",
        "requirements-lock.txt",
        "tests/test_spark.py",
        "tests/test_kafka.py",
        "tests/test_streaming.py",
        "notebooks/00_environment_verification.ipynb"
    ]

    missing = [
        name for name in required
        if not (ROOT / name).exists()
    ]

    assert not missing, f"Missing items: {missing}"

    return {
        "verified_items": len(required),
        "missing_items": missing
    }


# ============================================================
# 14. System resources
# ============================================================

def verify_resources():

    memory = psutil.virtual_memory()

    storage_d = shutil.disk_usage("D:\\")
    storage_c = shutil.disk_usage("C:\\")

    gib = 1024 ** 3

    return {
        "operating_system": platform.platform(),
        "physical_cores": psutil.cpu_count(logical=False),
        "logical_cores": psutil.cpu_count(logical=True),
        "total_ram_gb": round(memory.total / gib, 2),
        "available_ram_gb": round(memory.available / gib, 2),
        "c_drive_free_gb": round(storage_c.free / gib, 2),
        "d_drive_free_gb": round(storage_d.free / gib, 2)
    }


# ============================================================
# Execute all validation tests
# ============================================================

checks = [
    ("Python environment", verify_python),
    ("OpenJDK 17", verify_java),
    ("Apache Spark", verify_spark),
    ("Apache Kafka", verify_kafka),
    ("Python libraries", verify_libraries),
    ("Kafka messaging results", verify_kafka_report),
    ("Spark streaming results", verify_streaming_report),
    ("Apache Parquet storage", verify_parquet),
    ("Streaming checkpoints", verify_checkpoints),
    ("Machine learning test", verify_machine_learning),
    ("Jupyter kernel", verify_jupyter),
    ("Streamlit installation", verify_streamlit),
    ("Project workspace", verify_workspace),
    ("System resource inventory", verify_resources)
]

print("\nEXECUTING VALIDATION TESTS\n")

for name, function in checks:

    check(name, function)

passed = sum(
    item["status"] == "PASSED"
    for item in results
)

failed = len(results) - passed

# ============================================================
# Save consolidated JSON report
# ============================================================

report = {
    "project": "Real-Time Global News and Event Intelligence System",
    "phase": "Phase 1 - Environment Setup",
    "validation_timestamp":
        datetime.now(timezone.utc).isoformat(),
    "total_tests": len(results),
    "passed_tests": passed,
    "failed_tests": failed,
    "success_rate_percent":
        round(passed / len(results) * 100, 2),
    "overall_status":
        "PASSED" if failed == 0 else "FAILED",
    "results": results
}

json_path = REPORTS / "phase_01_environment_report.json"

json_path.write_text(
    json.dumps(report, indent=4),
    encoding="utf-8"
)

# ============================================================
# Save human-readable Markdown report
# ============================================================

lines = [
    "# Phase 1 - Environment Validation Report",
    "",
    "**Project:** Real-Time Global News and Event Intelligence System",
    "",
    f"**Validation timestamp:** {report['validation_timestamp']}",
    "",
    f"**Overall status:** {report['overall_status']}",
    "",
    "| Component | Status |",
    "|---|---|"
]

for item in results:

    lines.append(
        f"| {item['component']} | {item['status']} |"
    )

lines.extend([
    "",
    "## Validation summary",
    "",
    f"- Total tests: {len(results)}",
    f"- Passed: {passed}",
    f"- Failed: {failed}",
    f"- Success rate: {report['success_rate_percent']}%",
    "",
    "## System resources",
    "",
    "```json",
    json.dumps(
        details.get("System resource inventory", {}),
        indent=4
    ),
    "```"
])

md_path = REPORTS / "phase_01_environment_report.md"

md_path.write_text(
    "\n".join(lines),
    encoding="utf-8"
)

# ============================================================
# Display final summary
# ============================================================

print("\n" + "=" * 70)
print("FINAL VALIDATION SUMMARY")
print("=" * 70)

print("Total tests:", len(results))
print("Passed tests:", passed)
print("Failed tests:", failed)

print(
    "Success rate:",
    report["success_rate_percent"],
    "%"
)

print("\nSYSTEM RESOURCES")

for name, value in details.get(
    "System resource inventory", {}
).items():

    print(f"{name}: {value}")

print("\nREPORT FILES")
print(json_path)
print(md_path)

if failed:
    print("\nENVIRONMENT VALIDATION FAILED")
    sys.exit(1)

print("\n" + "=" * 70)
print("SUCCESS: ALL ENVIRONMENT TESTS PASSED")
print("PHASE 1 COMPLETED SUCCESSFULLY")
print("=" * 70)
