import sys
import importlib
import importlib.metadata
import platform

packages = {
    "pyspark": "pyspark",
    "requests": "requests",
    "httpx": "httpx",
    "confluent-kafka": "confluent_kafka",
    "numpy": "numpy",
    "pandas": "pandas",
    "pyarrow": "pyarrow",
    "fastparquet": "fastparquet",
    "scipy": "scipy",
    "statsmodels": "statsmodels",
    "scikit-learn": "sklearn",
    "joblib": "joblib",
    "matplotlib": "matplotlib",
    "seaborn": "seaborn",
    "plotly": "plotly",
    "pycountry": "pycountry",
    "streamlit": "streamlit",
    "jupyterlab": "jupyterlab",
    "ipykernel": "ipykernel",
    "schedule": "schedule",
    "python-dotenv": "dotenv",
    "pyyaml": "yaml",
    "psutil": "psutil",
    "loguru": "loguru",
    "pytest": "pytest",
    "tqdm": "tqdm",
}

print("=" * 65)
print("PYTHON LIBRARIES VERIFICATION")
print("=" * 65)

print("Python:", sys.version.split()[0])
print("Platform:", platform.platform())
print("Executable:", sys.executable)

print("-" * 65)
print(f"{'PACKAGE':25} {'VERSION':15} STATUS")
print("-" * 65)

passed = 0
failed = 0

for package, module in packages.items():
    try:
        importlib.import_module(module)
        version = importlib.metadata.version(package)

        print(f"{package:25} {version:15} [OK]")

        passed += 1

    except Exception as error:
        print(f"{package:25} [FAILED] {error}")
        failed += 1

print("-" * 65)
print("Total packages:", len(packages))
print("Successful:", passed)
print("Failed:", failed)

# Test available system resources

import psutil

memory = psutil.virtual_memory()

print("\nSYSTEM RESOURCES")
print("Total RAM:", round(memory.total / (1024 ** 3), 2), "GB")
print("Available RAM:", round(memory.available / (1024 ** 3), 2), "GB")
print("Logical CPU cores:", psutil.cpu_count())

if failed:
    sys.exit(1)

print("\n" + "=" * 65)
print("SUCCESS: ALL PYTHON LIBRARIES VERIFIED")
print("=" * 65)
