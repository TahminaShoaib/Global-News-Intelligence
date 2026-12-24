import json
import sys
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd

from gdelt_schema import GDELT_COLUMNS, CORE_COLUMNS


# ============================================================
# 1. Project configuration
# ============================================================

ROOT = Path(__file__).resolve().parents[2]

CONFIG = ROOT / "config"
REPORTS = ROOT / "reports"

CODEBOOK = (
    "https://data.gdeltproject.org/documentation/"
    "GDELT-Event_Codebook-V2.0.pdf"
)

print("=" * 70)
print("GDELT 2.0 FORMAL DATA DICTIONARY")
print("=" * 70)


# ============================================================
# 2. Load previous acquisition report
# ============================================================

print("\n[1] LOADING PREVIOUS ACQUISITION REPORT")

acquisition_path = (
    REPORTS / "first_gdelt_acquisition_report.json"
)

if not acquisition_path.exists():
    raise FileNotFoundError(
        "Step 2.4 acquisition report not found."
    )

acquisition = json.loads(
    acquisition_path.read_text(
        encoding="utf-8-sig"
    )
)

assert acquisition["status"] == "PASSED"

dataset_path = Path(
    acquisition["structural_validation"][
        "validated_file"
    ]
)

if not dataset_path.exists():
    raise FileNotFoundError(
        f"Dataset not found: {dataset_path}"
    )

print("[OK] Source dataset:", dataset_path)


# ============================================================
# 3. Define metadata structure
# ============================================================

dictionary = {}


def add_variable(
    name,
    group,
    definition,
    analytical_type="string",
    measurement_scale="Nominal",
    permissible_values="Valid source value",
    nullable=True,
    validation_rule="Preserve as string",
    application="Descriptive analysis"
):
    """Register metadata for one GDELT variable."""

    dictionary[name] = {
        "variable_name": name,
        "variable_group": group,
        "definition": definition,
        "raw_data_type": "string",
        "analytical_data_type": analytical_type,
        "measurement_scale": measurement_scale,
        "permissible_values": permissible_values,
        "nullable": nullable,
        "validation_rule": validation_rule,
        "core_variable": name in CORE_COLUMNS,
        "analytical_application": application
    }


# ============================================================
# 4. Identification and temporal variables
# ============================================================

add_variable(
    "GLOBALEVENTID",
    "Identification and time",
    "Identifier assigned to the event record.",
    "long",
    "Nominal",
    "Positive integer",
    False,
    "Positive and unique in analytical event table",
    "Primary key and deduplication"
)

add_variable(
    "SQLDATE",
    "Identification and time",
    "Calendar date associated with the reported event.",
    "date",
    "Interval",
    "YYYYMMDD",
    False,
    "Valid calendar date",
    "Historical event trends"
)

add_variable(
    "MonthYear",
    "Identification and time",
    "Year and month of the reported event.",
    "string",
    "Temporal",
    "YYYYMM",
    False,
    "Consistent with SQLDATE",
    "Monthly aggregation"
)

add_variable(
    "Year",
    "Identification and time",
    "Calendar year of the reported event.",
    "integer",
    "Interval",
    "Four-digit year",
    False,
    "Consistent with SQLDATE",
    "Annual trends"
)

add_variable(
    "FractionDate",
    "Identification and time",
    "Approximate decimal representation of event date.",
    "double",
    "Approximate interval",
    "Decimal year",
    True,
    "Finite numeric value",
    "Historical temporal analysis"
)


# ============================================================
# 5. Actor 1 and Actor 2 metadata
# ============================================================

actor_definitions = {
    "Code": (
        "Composite actor identifier",
        "Actor identification"
    ),
    "Name": (
        "Name or label assigned to the actor",
        "Actor frequency analysis"
    ),
    "CountryCode": (
        "Country affiliation assigned to the actor",
        "International interaction analysis"
    ),
    "KnownGroupCode": (
        "Recognised organisation or group identifier",
        "Organisation analysis"
    ),
    "EthnicCode": (
        "Encoded ethnic affiliation",
        "Optional descriptive metadata"
    ),
    "Religion1Code": (
        "First encoded religious affiliation",
        "Optional descriptive metadata"
    ),
    "Religion2Code": (
        "Additional encoded religious affiliation",
        "Optional descriptive metadata"
    ),
    "Type1Code": (
        "Primary actor role classification",
        "Actor role analysis"
    ),
    "Type2Code": (
        "Secondary actor role classification",
        "Additional role analysis"
    ),
    "Type3Code": (
        "Additional actor role classification",
        "Additional role analysis"
    )
}

for actor in ["Actor1", "Actor2"]:

    for suffix, information in actor_definitions.items():

        definition, application = information

        add_variable(
            name=f"{actor}{suffix}",
            group=f"{actor} attributes",
            definition=f"{actor}: {definition}.",
            analytical_type="string",
            measurement_scale="Nominal",
            permissible_values=(
                "Source label or applicable CAMEO code"
            ),
            nullable=True,
            validation_rule=(
                "Preserve text and audit unknown codes"
            ),
            application=application
        )


# ============================================================
# 6. Event action attributes
# ============================================================

add_variable(
    "IsRootEvent",
    "Event actions",
    "Indicator associated with lead-paragraph extraction.",
    "integer",
    "Binary nominal",
    "0 or 1",
    False,
    "Value in {0, 1}",
    "Event prominence analysis"
)

for column, definition, pattern in [
    (
        "EventCode",
        "Detailed coded action.",
        "3-4 digit CAMEO code"
    ),
    (
        "EventBaseCode",
        "Intermediate action classification.",
        "3-digit CAMEO code"
    ),
    (
        "EventRootCode",
        "Broad action classification.",
        "2-digit CAMEO code"
    )
]:

    add_variable(
        column,
        "Event actions",
        definition,
        "string",
        "Nominal",
        pattern,
        False,
        "Check official code list; preserve leading zeros",
        "Event category analysis"
    )

add_variable(
    "QuadClass",
    "Event actions",
    "Four-category cooperation and conflict grouping.",
    "integer",
    "Nominal",
    "1, 2, 3, 4",
    False,
    "Value in {1, 2, 3, 4}",
    "Cooperation and conflict proportions"
)

add_variable(
    "GoldsteinScale",
    "Event actions",
    "Preassigned theoretical impact of the coded action.",
    "double",
    "Interval-like score",
    "-10 to 10",
    True,
    "Finite value between -10 and 10",
    "Action-type impact analysis"
)


# ============================================================
# 7. Media coverage attributes
# ============================================================

coverage_variables = {
    "NumMentions": (
        "Event references during initial detection",
        "Reporting intensity proxy"
    ),
    "NumSources": (
        "Source count during initial detection",
        "Source coverage proxy"
    ),
    "NumArticles": (
        "Document count during initial detection",
        "Article coverage proxy"
    )
}

for name, information in coverage_variables.items():

    definition, application = information

    add_variable(
        name,
        "Media coverage",
        definition,
        "integer",
        "Ratio",
        "Non-negative integer",
        True,
        "Integer greater than or equal to zero",
        application
    )

add_variable(
    "AvgTone",
    "Media coverage",
    "Average textual tone of associated documents.",
    "double",
    "Interval-like score",
    "-100 to 100",
    True,
    "Finite value between -100 and 100",
    "Media tone and anomaly analysis"
)


# ============================================================
# 8. Geographical attributes
# ============================================================

for prefix, group in [
    ("Actor1Geo", "Actor 1 geography"),
    ("Actor2Geo", "Actor 2 geography"),
    ("ActionGeo", "Action geography")
]:

    add_variable(
        f"{prefix}_Type",
        group,
        "Geographical resolution category.",
        "integer",
        "Nominal",
        "0, 1, 2, 3, 4, 5",
        True,
        "Value in {0, 1, 2, 3, 4, 5}",
        "Spatial resolution assessment"
    )

    add_variable(
        f"{prefix}_FullName",
        group,
        "Matched geographical location name.",
        "string",
        "Nominal",
        "Location label",
        True,
        "Preserve original geographical label",
        "Geographical identification"
    )

    add_variable(
        f"{prefix}_CountryCode",
        group,
        "Country identifier for the matched location.",
        "string",
        "Nominal",
        "Applicable GDELT FIPS country code",
        True,
        "Validate using geographical code lookup",
        "Country-level mapping"
    )

    add_variable(
        f"{prefix}_ADM1Code",
        group,
        "First-level administrative area identifier.",
        "string",
        "Nominal",
        "Administrative area code",
        True,
        "Preserve identifier as string",
        "Regional analysis"
    )

    add_variable(
        f"{prefix}_ADM2Code",
        group,
        "Second-level administrative area identifier.",
        "string",
        "Nominal",
        "Administrative area code",
        True,
        "Preserve identifier as string",
        "Subregional analysis"
    )

    add_variable(
        f"{prefix}_Lat",
        group,
        "Latitude of the resolved geographical location.",
        "double",
        "Spatial coordinate",
        "-90 to 90",
        True,
        "Finite value between -90 and 90",
        "Geographical mapping"
    )

    add_variable(
        f"{prefix}_Long",
        group,
        "Longitude of the resolved geographical location.",
        "double",
        "Spatial coordinate",
        "-180 to 180",
        True,
        "Finite value between -180 and 180",
        "Geographical mapping"
    )

    add_variable(
        f"{prefix}_FeatureID",
        group,
        "Identifier of the matched geographical feature.",
        "string",
        "Nominal",
        "Geographical feature identifier",
        True,
        "Preserve identifier as string",
        "Geographical reference matching"
    )


# ============================================================
# 9. Data management attributes
# ============================================================

add_variable(
    "DATEADDED",
    "Data management",
    "UTC timestamp associated with database insertion.",
    "timestamp",
    "Interval",
    "YYYYMMDDHHMMSS",
    False,
    "Valid UTC timestamp",
    "Streaming window and freshness analysis"
)

add_variable(
    "SOURCEURL",
    "Data management",
    "Reference to an associated source document.",
    "string",
    "Nominal",
    "Source URL or source reference",
    True,
    "Audit URL structure when present",
    "Data provenance and source analysis"
)


# ============================================================
# 10. Verify complete metadata coverage
# ============================================================

print("\n[2] VERIFYING METADATA COVERAGE")

missing_variables = (
    set(GDELT_COLUMNS) - set(dictionary)
)

unexpected_variables = (
    set(dictionary) - set(GDELT_COLUMNS)
)

assert not missing_variables, missing_variables
assert not unexpected_variables, unexpected_variables
assert len(dictionary) == 61

print("[PASS] All 61 variables defined.")


# ============================================================
# 11. Load the actual GDELT dataset
# ============================================================

print("\n[3] PROFILING ACTUAL GDELT DATA")

df = pd.read_csv(
    dataset_path,
    sep="\t",
    header=None,
    names=GDELT_COLUMNS,
    dtype="string",
    quoting=3,
    keep_default_na=False,
    encoding="utf-8"
)

df = df.replace("", pd.NA)

total_records = len(df)

assert total_records > 0
assert len(df.columns) == 61

assert total_records == acquisition[
    "structural_validation"
]["valid_records"]

print("Actual records:", total_records)
print("Original columns:", len(df.columns))


# ============================================================
# 12. Incorporate actual observed statistics
# ============================================================

print("\n[4] GENERATING EMPIRICAL VARIABLE PROFILES")

records = []

for position, column in enumerate(
    GDELT_COLUMNS,
    start=1
):

    metadata = dictionary[column].copy()

    values = df[column]

    observed = values.dropna()

    missing_count = int(
        values.isna().sum()
    )

    non_missing_count = int(
        values.notna().sum()
    )

    metadata["column_position"] = position

    metadata["example_value"] = (
        str(observed.iloc[0])
        if not observed.empty
        else None
    )

    metadata["total_records"] = total_records

    metadata["non_missing_count"] = (
        non_missing_count
    )

    metadata["missing_count"] = (
        missing_count
    )

    metadata["missing_percentage"] = round(
        missing_count / total_records * 100,
        4
    )

    metadata["completeness_percentage"] = round(
        non_missing_count / total_records * 100,
        4
    )

    metadata["distinct_non_missing_values"] = int(
        observed.nunique()
    )

    metadata["observed_minimum"] = None
    metadata["observed_maximum"] = None
    metadata["numeric_conversion_failures"] = None

    if metadata["analytical_data_type"] in {
        "integer", "long", "double"
    }:

        numeric = pd.to_numeric(
            observed,
            errors="coerce"
        )

        metadata["numeric_conversion_failures"] = int(
            numeric.isna().sum()
        )

        numeric_valid = numeric.dropna()

        if not numeric_valid.empty:

            metadata["observed_minimum"] = str(
                numeric_valid.min()
            )

            metadata["observed_maximum"] = str(
                numeric_valid.max()
            )

    records.append(metadata)


# ============================================================
# 13. Create formal dictionary DataFrame
# ============================================================

dictionary_df = pd.DataFrame(records)

column_order = [
    "column_position",
    "variable_name",
    "variable_group",
    "definition",
    "raw_data_type",
    "analytical_data_type",
    "measurement_scale",
    "permissible_values",
    "nullable",
    "validation_rule",
    "core_variable",
    "analytical_application",
    "example_value",
    "total_records",
    "non_missing_count",
    "missing_count",
    "missing_percentage",
    "completeness_percentage",
    "distinct_non_missing_values",
    "observed_minimum",
    "observed_maximum",
    "numeric_conversion_failures"
]

dictionary_df = dictionary_df[column_order]

assert len(dictionary_df) == 61

assert int(
    dictionary_df["core_variable"].sum()
) == 25

assert dictionary_df[
    "variable_name"
].is_unique

print("[PASS] Dictionary created.")
print("Dictionary dimensions:", dictionary_df.shape)


# ============================================================
# 14. Export complete data dictionary
# ============================================================

print("\n[5] EXPORTING FORMAL DATA DICTIONARY")

csv_path = CONFIG / "gdelt_data_dictionary.csv"

dictionary_df.to_csv(
    csv_path,
    index=False,
    encoding="utf-8-sig"
)

json_path = CONFIG / "gdelt_data_dictionary.json"

dictionary_document = {
    "dataset": "GDELT 2.0 Events",
    "source_codebook": CODEBOOK,
    "source_dataset": str(dataset_path),
    "created_at_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "total_variables": 61,
    "core_variables": 25,
    "profiled_records": total_records,
    "profile_scope": "First acquired GDELT batch",
    "variables": records
}

json_path.write_text(
    json.dumps(
        dictionary_document,
        indent=4,
        ensure_ascii=False,
        allow_nan=False
    ),
    encoding="utf-8"
)

print("[OK]", csv_path)
print("[OK]", json_path)


# ============================================================
# 15. Export analytical Spark schema
# ============================================================

print("\n[6] GENERATING SPARK SCHEMA")

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    DateType,
    TimestampType
)

spark_types = {
    "string": StringType(),
    "integer": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "date": DateType(),
    "timestamp": TimestampType()
}

raw_schema = StructType([
    StructField(
        column,
        StringType(),
        True
    )
    for column in GDELT_COLUMNS
])

analytical_schema = StructType([
    StructField(
        row["variable_name"],
        spark_types[
            row["analytical_data_type"]
        ],
        True
    )
    for row in records
])

raw_schema_path = (
    CONFIG / "gdelt_raw_spark_schema.json"
)

analytical_schema_path = (
    CONFIG / "gdelt_analytical_spark_schema.json"
)

raw_schema_path.write_text(
    json.dumps(
        raw_schema.jsonValue(),
        indent=4
    ),
    encoding="utf-8"
)

analytical_schema_path.write_text(
    json.dumps(
        analytical_schema.jsonValue(),
        indent=4
    ),
    encoding="utf-8"
)

print("[OK] Raw Spark schema saved.")
print("[OK] Analytical Spark schema saved.")


# ============================================================
# 16. Export core variable selection
# ============================================================

print("\n[7] EXPORTING CORE VARIABLE SELECTION")

core_dictionary = dictionary_df[
    dictionary_df["core_variable"]
].copy()

core_dictionary.to_csv(
    CONFIG / "gdelt_core_variables.csv",
    index=False,
    encoding="utf-8-sig"
)

(CONFIG / "gdelt_core_columns.json").write_text(
    json.dumps(
        CORE_COLUMNS,
        indent=4
    ),
    encoding="utf-8"
)

print("[OK] All 25 core variables exported.")


# ============================================================
# 17. Generate missing-value profile
# ============================================================

print("\n[8] ANALYSING VARIABLE COMPLETENESS")

missing_profile = dictionary_df[
    [
        "variable_name",
        "variable_group",
        "core_variable",
        "missing_count",
        "missing_percentage",
        "completeness_percentage"
    ]
].sort_values(
    "missing_percentage",
    ascending=False
)

missing_profile.to_csv(
    REPORTS / "gdelt_variable_completeness.csv",
    index=False,
    encoding="utf-8-sig"
)

print("\nTOP 10 VARIABLES WITH HIGHEST MISSINGNESS")

print(
    missing_profile.head(10)
    .to_string(index=False)
)

print("\nCORE VARIABLE COMPLETENESS")

print(
    missing_profile[
        missing_profile["core_variable"]
    ].to_string(index=False)
)


# ============================================================
# 18. Generate data dictionary visualisations
# ============================================================

print("\n[9] GENERATING DATA QUALITY VISUALISATIONS")

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

top_missing = (
    missing_profile.head(15)
    .sort_values("missing_percentage")
)

fig, ax = plt.subplots(
    figsize=(11, 7)
)

ax.barh(
    top_missing["variable_name"],
    top_missing["missing_percentage"],
    color="steelblue"
)

ax.set_xlabel("Missing values (%)")
ax.set_title(
    "GDELT: Top 15 Variables by Missingness"
)

ax.set_xlim(0, 100)
ax.grid(axis="x", alpha=0.25)

fig.tight_layout()

fig.savefig(
    REPORTS / "gdelt_missingness_top15.png",
    dpi=180
)

plt.close(fig)

group_counts = (
    dictionary_df["variable_group"]
    .value_counts()
    .sort_values()
)

fig, ax = plt.subplots(
    figsize=(10, 6)
)

ax.barh(
    group_counts.index,
    group_counts.values,
    color="teal"
)

ax.set_xlabel("Number of variables")
ax.set_title(
    "GDELT Variables by Functional Group"
)

fig.tight_layout()

fig.savefig(
    REPORTS / "gdelt_variable_groups.png",
    dpi=180
)

plt.close(fig)

print("[OK] Missingness chart saved.")
print("[OK] Variable group chart saved.")


# ============================================================
# 19. Generate human-readable documentation
# ============================================================

print("\n[10] CREATING DOCUMENTATION")

markdown_lines = [
    "# GDELT 2.0 Events Data Dictionary",
    "",
    f"Source codebook: {CODEBOOK}",
    "",
    f"Profiled records: {total_records}",
    "",
    "Total original variables: 61",
    "",
    "Core analytical variables: 25",
    "",
    "The observed profile is based on the first acquired batch.",
    "",
    "| Position | Variable | Type | Definition | Core |",
    "|---:|---|---|---|---|"
]

for row in records:

    markdown_lines.append(
        f"| {row['column_position']} "
        f"| {row['variable_name']} "
        f"| {row['analytical_data_type']} "
        f"| {row['definition']} "
        f"| {'Yes' if row['core_variable'] else 'No'} |"
    )

markdown_lines.extend([
    "",
    "## Data quality policy",
    "",
    "- Preserve original raw records.",
    "- Preserve leading zeros in categorical codes.",
    "- Audit missing values before imputation.",
    "- Validate numerical and geographical ranges.",
    "- Quarantine structurally invalid records.",
    "- Treat validation rules as project policies."
])

markdown_path = (
    REPORTS / "gdelt_data_dictionary.md"
)

markdown_path.write_text(
    "\n".join(markdown_lines),
    encoding="utf-8"
)

print("[OK] Documentation saved.")


# ============================================================
# 20. Generate final verification report
# ============================================================

print("\n[11] GENERATING VERIFICATION REPORT")

total_cells = total_records * 61

total_missing = int(
    dictionary_df["missing_count"].sum()
)

complete_variables = int(
    (
        dictionary_df["missing_count"] == 0
    ).sum()
)

fully_missing_variables = int(
    (
        dictionary_df["missing_count"]
        == total_records
    ).sum()
)

required_missing = dictionary_df[
    (~dictionary_df["nullable"])
    & (dictionary_df["missing_count"] > 0)
]["variable_name"].tolist()

report = {
    "phase": "Phase 2",
    "step": "2.5",
    "status": "PASSED",
    "created_at_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "total_variables": 61,
    "core_variables": 25,
    "profiled_records": total_records,
    "total_data_cells": total_cells,
    "total_missing_cells": total_missing,
    "overall_missing_percentage": round(
        total_missing / total_cells * 100,
        4
    ),
    "complete_variables": complete_variables,
    "fully_missing_variables": fully_missing_variables,
    "required_variables_with_missing_values":
        required_missing,
    "variable_groups": {
        str(key): int(value)
        for key, value in group_counts.items()
    },
    "analytical_data_types": {
        str(key): int(value)
        for key, value in dictionary_df[
            "analytical_data_type"
        ].value_counts().items()
    },
    "dictionary_csv": str(csv_path),
    "dictionary_json": str(json_path),
    "raw_spark_schema": str(raw_schema_path),
    "analytical_spark_schema": str(
        analytical_schema_path
    )
}

report_path = (
    REPORTS / "gdelt_data_dictionary_report.json"
)

report_path.write_text(
    json.dumps(report, indent=4),
    encoding="utf-8"
)

print("\n" + "=" * 70)
print("DATA DICTIONARY VERIFICATION SUMMARY")
print("=" * 70)

print("Original variables:", 61)
print("Core variables:", 25)
print("Profiled records:", total_records)

print(
    "Complete variables:",
    complete_variables
)

print(
    "Fully missing variables:",
    fully_missing_variables
)

print(
    "Overall missing percentage:",
    report["overall_missing_percentage"]
)

print(
    "Required fields with missing values:",
    required_missing
)

print("\nANALYTICAL DATA TYPES")

print(
    dictionary_df["analytical_data_type"]
    .value_counts()
    .to_string()
)

print("\nReport:", report_path)

print("\n" + "=" * 70)
print("SUCCESS: GDELT DATA DICTIONARY CREATED")
print("=" * 70)
