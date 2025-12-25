# Databricks notebook source
# ===========================================
# Excel → DataFrame → Delta Table (case-sensitive joins)
# ===========================================

import pandas as pd
import io
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ExcelToDelta").getOrCreate()

# ---------------------------------------------
# 1. PARAMETERS
# ---------------------------------------------
excel_path = "/dbfs/FileStore/shared_uploads/vijaya.gedela1@nhs.net/pass1_expected_fields_test_regex-3.xlsx"

dataset_id_input = dbutils.widgets.get("dataset_id").strip()
try:
    dbutils.widgets.text("dataset_id", "", "Dataset ID (optional)")
    dataset_id_input = dbutils.widgets.get("dataset_id").strip()
except NameError:
    pass

target_file_path = "/dbfs/FileStore/shared_uploads/vijaya.gedela1@nhs.net/pass1_expected_fields_test_regex.xlsx"

# ---------------------------------------------
# 2. READ SHEETS
# ---------------------------------------------
sheet1 = pd.read_excel(excel_path, sheet_name="input-columns-semantic-names")
sheet2 = pd.read_excel(excel_path, sheet_name="semantic-names-output-columns")
sheet3 = pd.read_excel(excel_path, sheet_name="regex-keys")

sheet1.columns = [c.strip() for c in sheet1.columns]
sheet2.columns = [c.strip() for c in sheet2.columns]
sheet3.columns = [c.strip() for c in sheet3.columns]

# ---------------------------------------------
# 3. FILTER rows from sheet2 by DatasetId
#    (include NULL datasetid rows too)
# ---------------------------------------------
if dataset_id_input:
    # filter by dataset + NULL (current behaviour)
    filtered = sheet2[
        (sheet2["DatasetId"] == dataset_id_input) | (sheet2["DatasetId"].isna())
    ].copy()
else:
    # no dataset_id passed -> include all rows
    filtered = sheet2.copy()

# ---------------------------------------------
# 4. JOIN sheet1 + sheet2 ON Semantic Names (case-sensitive)
# ---------------------------------------------
sheet1["Semantic Names"] = sheet1["Semantic Names"].astype(str)
filtered["Semantic Names"] = filtered["Semantic Names"].astype(str)

joined = pd.merge(
    sheet1,
    filtered,
    on="Semantic Names",
    how="inner",
    suffixes=("_input", "_out"),
    validate="many_to_many"
)

# ---------------------------------------------
# 5. REPLACE #{columnName} placeholder
#     in 'Output Columns' with 'Input Columns'
# ---------------------------------------------
def replace_placeholder(template, input_col):
    if pd.isna(template):
        return None
    return template.replace("#{columnName}", str(input_col))


joined["expected_field_name"] = joined.apply(
    lambda r: replace_placeholder(r["Output Columns"], r["Input Columns"]),
    axis=1
)

# ---------------------------------------------
# 6. JOIN with regex sheet (case-sensitive join on 'Regex Keys')
# ---------------------------------------------
sheet3["Regex Keys"] = sheet3["Regex Keys"].astype(str)
joined["Regex Keys"] = joined["Regex Keys"].astype(str)

joined = pd.merge(
    joined,
    sheet3,
    on="Regex Keys",
    how="left",
    validate="many_to_many"
)

# ---------------------------------------------
# 7. SELECT and RENAME final columns
# ---------------------------------------------
result = joined[["Input Columns", "expected_field_name", "Regex"]].rename(
    columns={
        "Input Columns": "field_name",
        "Regex": "value_format_regex"
    }
)

print("Preview of Final DataFrame:")
# Write Excel to memory buffer instead of disk
with io.BytesIO() as buffer:
    result.to_excel(buffer, index=False, sheet_name="Sheet1", engine="openpyxl")
    buffer.seek(0)
    with open(target_file_path, "wb") as f:
        f.write(buffer.read())

print(f"Excel file successfully written to: {target_file_path}")


# COMMAND ----------

import pandas as pd
import boto3

# Read the file from Databricks File Store
file_name = 'pass1_expected_fields_test_regex.xlsx'
file_path = '/dbfs/FileStore/shared_uploads/vijaya.gedela1@nhs.net/' + file_name

with open(file_path, "rb") as f:
    file_data = f.read()
s3 = boto3.client("s3")
# Upload to the config s3 bucket folder
bucket_name = 'nhsd-dspp-core-ref-pet-target'
s3_folder = 'testing_dashboard/'
response = s3.list_objects_v2(Bucket=bucket_name, Prefix=s3_folder)
s3.put_object(Bucket=bucket_name, Key=s3_folder + file_name, Body=file_data)
print(f"Uploaded '{file_name}' to 's3://{bucket_name}/{s3_folder}'")

# COMMAND ----------

import pandas as pd
import numpy as np
bucket_name = 'nhsd-dspp-core-ref-pet-target'
s3_folder = 'testing_dashboard'
file_name = 'pass1_expected_fields_test_regex.xlsx'
SPEC_XLSX_S3 = f"s3://{bucket_name}/{s3_folder}/{file_name}"
SPEC_SHEET = "Sheet1"

# Read Excel directly from S3
df_pd = pd.read_excel(
    SPEC_XLSX_S3,
    sheet_name=SPEC_SHEET,
    engine="openpyxl",
    storage_options={"anon": False}
)

# Normalize column names
lower_cols = {c.lower().strip(): c for c in df_pd.columns}
def pick(col_key):
    for k, v in lower_cols.items():
        if k == col_key:
            return v
    raise ValueError(
        f"Column '{col_key}' not found in Excel (expect field_name, expected_field_name, value_format_regex)."
    )

# Keep nulls intact
df_pd2 = df_pd[
    [pick("field_name"), pick("expected_field_name"), pick("value_format_regex")]
].copy()

df_pd2.columns = ["field_name", "expected_field_name", "value_format_regex"]

# Strip only non-null values
for c in df_pd2.columns:
    df_pd2[c] = df_pd2[c].apply(lambda x: x.strip() if isinstance(x, str) else x)

# Replace NaN with None (so Spark sees null)
df_pd2 = df_pd2.replace({np.nan: None})

# Convert to Spark DF
spec_sdf = spark.createDataFrame(df_pd2)

(spec_sdf.write
    .mode("overwrite")
    .format("delta")
    .saveAsTable("pet.ctrl_expected_fields"))

print("Loaded expected fields from Excel into Delta.")


# COMMAND ----------

# ===========================================
# Data Quality Dashboard (parameterised)
# - Optional: dataset_id, start_date, end_date
# - Filters data by _created_timestamp when dates are provided
# - Excludes _created_timestamp from schema checks
# ===========================================
from dsp.common.spark_helpers import table_exists
from pyspark.sql import functions as F, types as T
from pyspark.sql.utils import AnalysisException
from datetime import datetime
import os, json, re
from collections import defaultdict

# -----------------------------
# Parameters (widgets or env)
# -----------------------------
try:
    dbutils.widgets.text("dataset_id", "", "Dataset ID (optional)")
    dbutils.widgets.text("start_date", "", "Start date (YYYY-MM-DD or YYYY-MM-DD HH:mm:ss)")
    dbutils.widgets.text("end_date", "", "End date (YYYY-MM-DD or YYYY-MM-DD HH:mm:ss)")
    _ds = dbutils.widgets.get("dataset_id").strip()
    _sd = dbutils.widgets.get("start_date").strip()
    _ed = dbutils.widgets.get("end_date").strip()
except NameError:
    _ds = os.getenv("DATASET_ID", "").strip()
    _sd = os.getenv("START_DATE", "").strip()
    _ed = os.getenv("END_DATE", "").strip()

trg_pass1 = "_Pass1"
trg_pass2 = "_Dissemination"
dataset_id_param = _ds if _ds else None

def _norm_date(s, is_end=False):
    """Normalize date/time strings to 'yyyy-MM-dd HH:mm:ss' for Spark to_timestamp."""
    if not s:
        return None
    if " " in s:
        return s  # assume already with time
    # date-only -> expand to start/end of day
    return f"{s} {'23:59:59' if is_end else '00:00:00'}"

start_ts_str = _norm_date(_sd, is_end=False)
end_ts_str   = _norm_date(_ed, is_end=True)

# -----------------------------
# Configs
# -----------------------------
COUNT_NULLS_AS_VALID  = False
INVALID_SAMPLE_LIMIT  = 10
INVALID_DISTINCT_LIMIT = 5
STATUS_SUCCESS_VALUES  = {"success"}
STATUS_FAIL_VALUES     = {"fail", "failed", "error"}
now_ts = F.current_timestamp()

# -----------------------------
# Helper: load target table with date filtering
# -----------------------------
def _load_filtered_target_table(fqn: str, start_ts_str: str = None, end_ts_str: str = None):
    """
    Load target table and apply _created_timestamp filter if start/end are provided.
    This ensures all downstream operations only see filtered rows.
    """
    df_tbl = spark.table(fqn)
    ts_col = F.col("_created_timestamp").cast("timestamp")
    if start_ts_str:
        df_tbl = df_tbl.filter(
            ts_col >= F.to_timestamp(F.lit(start_ts_str), "yyyy-MM-dd HH:mm:ss")
        )
    if end_ts_str:
        df_tbl = df_tbl.filter(
            ts_col <= F.to_timestamp(F.lit(end_ts_str), "yyyy-MM-dd HH:mm:ss")
        )
    return df_tbl

# -----------------------------
# Sources (parameterised)
# -----------------------------
df_input_fields = spark.table("pet.ctrl_dataset_input_fields")
df_expected     = spark.table("pet.ctrl_expected_fields").filter("value_format_regex is not null")
df_log          = spark.table("pet.log_dataset_process")

if dataset_id_param:
    df_input_fields = df_input_fields.filter(F.col("dataset_id") == dataset_id_param)
    df_log          = df_log.filter(F.col("dataset_id") == dataset_id_param)

# -----------------------------
# 1) Process Run Tracking
# -----------------------------
df_runs = (
    df_log
    .withColumn("status_lc", F.lower(F.col("status")))
    .groupBy("dataset_id")
    .agg(
        F.count(F.lit(1)).alias("total_runs"),
        F.sum(
            F.when(F.col("status_lc").isin(list(STATUS_SUCCESS_VALUES)), 1).otherwise(0)
        ).alias("successful_runs"),
        F.sum(
            F.when(F.col("status_lc").isin(list(STATUS_FAIL_VALUES)), 1).otherwise(0)
        ).alias("failed_runs"),
    )
)

# -----------------------------
# 2) Targets + expected field map
# -----------------------------
cond_match = (F.col("i.field_name") == F.col("e.field_name"))

df_expected_mapped = (
    df_input_fields.alias("i")
    .join(df_expected.alias("e"), cond_match, "left")
    .select(
        F.col("i.dataset_id"),
        F.col("i.database_name"),
        F.col("i.table_name"),
        F.col("i.field_name"),
        F.col("i.field_name").alias("field_in_source"),  # source field name
        F.coalesce(F.col("e.expected_field_name"), F.col("i.field_name")).alias("expected_field_name"),
        F.col("e.value_format_regex").alias("value_format_regex"),
    )
    .dropDuplicates()
)

df_targets = (
    df_input_fields
    .select("dataset_id", "database_name", "table_name")
    # Exclude header tables generically (ids000header, *_header, HEADER, etc.)
    .filter(~F.lower(F.col("table_name")).contains("header"))
    .dropDuplicates()
    .withColumn(
        "target_table_fqn",
        F.when(
            F.col("dataset_id").endswith(trg_pass2),
            F.concat(F.lit("pet."), F.col("table_name"), F.lit("_dissemination")),
        )
        .when(
            F.col("dataset_id").endswith(trg_pass1),
            F.concat(F.lit("pet."), F.col("database_name"), F.lit("_"), F.col("table_name")),
        )
        .otherwise(F.lit(None).cast("string")),
    )
)

# -----------------------------
# 3) Actual column inventory
#     (exclude metadata column)
# -----------------------------
def collect_actual_columns(target_rows):
    rows = []
    for r in target_rows:
        dataset_id = r["dataset_id"]
        db         = r["database_name"]
        tbl        = r["table_name"]
        fqn        = r["target_table_fqn"]
        if not fqn:
            continue
        try:
            if table_exists(spark, fqn):
                # Use filtered table here as well (schema won't change, but we ensure consistent filtering)
                df_tbl = _load_filtered_target_table(fqn, start_ts_str=start_ts_str, end_ts_str=end_ts_str)
                cols = [c for c in df_tbl.columns if c != "_created_timestamp"]
                for c in cols:
                    rows.append((dataset_id, db, tbl, fqn, c))
        except AnalysisException:
            pass
    return rows

targets_local = df_targets.collect()
actual_rows   = collect_actual_columns(targets_local)

schema_actual = T.StructType(
    [
        T.StructField("dataset_id", T.StringType()),
        T.StructField("database_name", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("target_table_fqn", T.StringType()),
        T.StructField("actual_field_name", T.StringType()),
    ]
)

df_actual_columns = spark.createDataFrame(actual_rows, schema=schema_actual)

# -----------------------------
# 4) Field-name comparison
# -----------------------------
df_expected_for_join = (
    df_expected_mapped
    .join(df_targets, ["dataset_id", "database_name", "table_name"], "inner")
    .select("dataset_id", "database_name", "table_name", "target_table_fqn", "expected_field_name")
    .dropDuplicates()
)

join_cond = (
    (df_expected_for_join.dataset_id == df_actual_columns.dataset_id)
    & (df_expected_for_join.database_name == df_actual_columns.database_name)
    & (df_expected_for_join.table_name == df_actual_columns.table_name)
    & (df_expected_for_join.expected_field_name == df_actual_columns.actual_field_name)
)

df_field_name_audit = (
    df_expected_for_join.alias("exp")
    .join(df_actual_columns.alias("act"), join_cond, "fullouter")
    .select(
        F.coalesce(F.col("exp.dataset_id"), F.col("act.dataset_id")).alias("dataset_id"),
        F.coalesce(F.col("exp.database_name"), F.col("act.database_name")).alias("database_name"),
        F.coalesce(F.col("exp.table_name"), F.col("act.table_name")).alias("table_name"),
        F.coalesce(F.col("exp.target_table_fqn"), F.col("act.target_table_fqn")).alias("target_table_fqn"),
        F.col("exp.expected_field_name"),
        F.col("act.actual_field_name"),
    )
    .withColumn(
        "match_status",
        F.when(
            F.col("expected_field_name").isNotNull() & F.col("actual_field_name").isNotNull(),
            F.lit("MATCH"),
        )
        .when(
            F.col("expected_field_name").isNotNull() & F.col("actual_field_name").isNull(),
            F.lit("MISSING_IN_TARGET"),
        )
        .when(
            F.col("expected_field_name").isNull() & F.col("actual_field_name").isNotNull(),
            F.lit("EXTRA_IN_TARGET"),
        )
        .otherwise(F.lit("UNKNOWN")),
    )
)

# -----------------------------
# 5) Regex validation per field
#     (apply optional date filter on target table)
# -----------------------------
def _clean_pattern(p: str) -> str:
    if p is None:
        return p
    s = p.strip()
    if len(s) >= 2 and s[0] == "/" and s[-1] == "/":
        s = s[1:-1]
    return s

def _validate_regex(p: str):
    try:
        re.compile(p)
        return True, None
    except re.error as e:
        return False, str(e)

def run_regex_audit_safe(work_items, start_ts_str=None, end_ts_str=None):
    out = []
    for w in work_items:
        dataset_id = w["dataset_id"]
        db         = w["database_name"]
        tbl        = w["table_name"]
        field      = w["field_name"] if "field_name" in w else w["expected_field_name"]
        raw_regex  = w["value_format_regex"]
        fqn        = w["target_table_fqn"]

        regex = _clean_pattern(raw_regex)
        is_valid, err = _validate_regex(regex) if regex else (False, "Empty or NULL regex")

        row_count    = 0
        valid_cnt    = 0
        invalid_cnt  = 0
        sample       = []
        invalid_values = []

        if not fqn:
            out.append(
                (
                    dataset_id,
                    db,
                    tbl,
                    fqn,
                    field,
                    raw_regex,
                    row_count,
                    valid_cnt,
                    invalid_cnt,
                    json.dumps(sample),
                    "Missing target_table_fqn",
                    json.dumps(invalid_values),
                )
            )
            continue

        if not is_valid:
            out.append(
                (
                    dataset_id,
                    db,
                    tbl,
                    fqn,
                    field,
                    raw_regex,
                    row_count,
                    valid_cnt,
                    invalid_cnt,
                    json.dumps(sample),
                    err,
                    json.dumps(invalid_values),
                )
            )
            continue

        try:
            # Load target table with date filtering applied up-front
            df_tbl = _load_filtered_target_table(fqn, start_ts_str=start_ts_str, end_ts_str=end_ts_str)

            if field not in df_tbl.columns:
                out.append(
                    (
                        dataset_id,
                        db,
                        tbl,
                        fqn,
                        field,
                        raw_regex,
                        row_count,
                        valid_cnt,
                        invalid_cnt,
                        json.dumps(sample),
                        None,
                        json.dumps(invalid_values),
                    )
                )
                continue

            base = df_tbl.select(F.col(field).cast("string").alias("v"))
            row_count = base.count()

            if COUNT_NULLS_AS_VALID:
                valid_df    = base.filter(F.col("v").isNull() | F.col("v").rlike(regex))
                invalid_pred = F.col("v").isNotNull() & (~F.col("v").rlike(regex))
            else:
                valid_df    = base.filter(F.col("v").isNotNull() & F.col("v").rlike(regex))
                invalid_pred = F.col("v").isNull() | (~F.col("v").rlike(regex))

            valid_cnt   = valid_df.count()
            invalid_cnt = row_count - valid_cnt

            if invalid_cnt > 0:
                invalid_df_sample = base.exceptAll(valid_df).limit(INVALID_SAMPLE_LIMIT)
                sample = [r["v"] for r in invalid_df_sample.collect()]

                invalid_distinct = (
                    base.filter(invalid_pred)
                    .select("v")
                    .distinct()
                    .limit(INVALID_DISTINCT_LIMIT)
                )
                invalid_values = [r["v"] for r in invalid_distinct.collect()]

            out.append(
                (
                    dataset_id,
                    db,
                    tbl,
                    fqn,
                    field,
                    raw_regex,
                    row_count,
                    valid_cnt,
                    invalid_cnt,
                    json.dumps(sample),
                    None,
                    json.dumps(invalid_values),
                )
            )
        except AnalysisException:
            out.append(
                (
                    dataset_id,
                    db,
                    tbl,
                    fqn,
                    field,
                    raw_regex,
                    row_count,
                    valid_cnt,
                    invalid_cnt,
                    json.dumps(sample),
                    "AnalysisException when accessing table/column",
                    json.dumps(invalid_values),
                )
            )
    return out

# ---------- NEW: table-level union-of-invalid rows (Option 2) ----------
def compute_union_invalid_rows(work_items, start_ts_str=None, end_ts_str=None):
    """
    For each table (dataset_id, database_name, table_name, target_table_fqn),
    compute:
      - rows_scanned: total rows after date filter
      - rows_invalid: rows where ANY validated field is invalid
    """
    table_fields = defaultdict(list)

    # Group expected fields + regex per table
    for w in work_items:
        dataset_id = w["dataset_id"]
        db         = w["database_name"]
        tbl        = w["table_name"]
        fqn        = w["target_table_fqn"]
        field      = w["expected_field_name"]
        raw_regex  = w["value_format_regex"]
        table_fields[(dataset_id, db, tbl, fqn)].append((field, raw_regex))

    results = []
    for (dataset_id, db, tbl, fqn), fields in table_fields.items():
        if not fqn:
            results.append((dataset_id, db, tbl, fqn, 0, 0))
            continue
        try:
            df_tbl = _load_filtered_target_table(fqn, start_ts_str=start_ts_str, end_ts_str=end_ts_str)
            rows_scanned = df_tbl.count()
            if rows_scanned == 0:
                results.append((dataset_id, db, tbl, fqn, 0, 0))
                continue

            invalid_pred = None
            for field, raw_regex in fields:
                regex = _clean_pattern(raw_regex)
                if not regex:
                    continue
                # If field not present in target table, do not mark rows invalid for this regex
                if field not in df_tbl.columns:
                    continue
                col = F.col(field).cast("string")
                if COUNT_NULLS_AS_VALID:
                    cond = col.isNotNull() & (~col.rlike(regex))
                else:
                    cond = col.isNull() | (~col.rlike(regex))
                invalid_pred = cond if invalid_pred is None else (invalid_pred | cond)

            if invalid_pred is None:
                rows_invalid = 0
            else:
                rows_invalid = df_tbl.filter(invalid_pred).count()

            results.append((dataset_id, db, tbl, fqn, rows_scanned, rows_invalid))
        except AnalysisException:
            results.append((dataset_id, db, tbl, fqn, 0, 0))
    return results

# Build worklist for regex validation
df_worklist = (
    df_expected_mapped
    .filter(F.col("value_format_regex").isNotNull())
    .join(df_targets, ["dataset_id", "database_name", "table_name"], "inner")
    .select(
        "dataset_id",
        "database_name",
        "table_name",
        "target_table_fqn",
        "expected_field_name",
        "value_format_regex",
    )
    .dropDuplicates()
)

work_local = df_worklist.collect()

# Per-field regex audit (existing logic)
regex_rows = run_regex_audit_safe(
    work_local, start_ts_str=start_ts_str, end_ts_str=end_ts_str
)

schema_regex = T.StructType(
    [
        T.StructField("dataset_id", T.StringType()),
        T.StructField("database_name", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("target_table_fqn", T.StringType()),
        T.StructField("field_name", T.StringType()),
        T.StructField("value_format_regex", T.StringType()),
        T.StructField("row_count", T.LongType()),
        T.StructField("valid_count", T.LongType()),
        T.StructField("invalid_count", T.LongType()),
        T.StructField("sample_invalid_json", T.StringType()),
        T.StructField("pattern_error", T.StringType()),
        T.StructField("invalid_distinct_json", T.StringType()),
    ]
)

df_regex_audit = spark.createDataFrame(regex_rows, schema=schema_regex)

# NEW helper: field-level metrics view keyed by expected_field_name
df_regex_field = (
    df_regex_audit
    .select(
        "dataset_id",
        "database_name",
        "table_name",
        "target_table_fqn",
        "field_name",
        "row_count",
        "valid_count",
        "invalid_count",
    )
    .withColumnRenamed("field_name", "expected_field_name")
)

# NEW: table-level union-of-invalid stats
union_rows = compute_union_invalid_rows(
    work_local, start_ts_str=start_ts_str, end_ts_str=end_ts_str
)

schema_union = T.StructType(
    [
        T.StructField("dataset_id", T.StringType()),
        T.StructField("database_name", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("target_table_fqn", T.StringType()),
        T.StructField("union_rows_scanned", T.LongType()),
        T.StructField("union_rows_invalid", T.LongType()),
    ]
)

df_union_stats = spark.createDataFrame(union_rows, schema_union)

# -----------------------------
# 6) Rollups
# -----------------------------
# Rollup based on field-name audit
df_schema_rollup = (
    df_field_name_audit
    .groupBy("dataset_id", "database_name", "table_name", "target_table_fqn")
    .agg(
        F.sum(F.when(F.col("match_status") == "MATCH", 1).otherwise(0)).alias(
            "matched_fields"
        ),
        F.sum(
            F.when(F.col("match_status") == "MISSING_IN_TARGET", 1).otherwise(0)
        ).alias("missing_fields"),
        F.sum(
            F.when(F.col("match_status") == "EXTRA_IN_TARGET", 1).otherwise(0)
        ).alias("extra_fields"),
        F.count(F.lit(1)).alias("schema_rows"),  # keeps "num_of_fields_in_trg" exactly as before
    )
)

# Expected-field totals per table (exclude _created_timestamp)
keys = ["dataset_id", "database_name", "table_name", "target_table_fqn"]

df_expected_counts = (
    df_expected_for_join
    .filter(F.col("expected_field_name") != "_created_timestamp")
    .groupBy(*keys)
    .agg(F.countDistinct("expected_field_name").alias("expected_fields_total"))
)

df_missing_detail = (
    df_field_name_audit
    .filter(F.col("match_status") == "MISSING_IN_TARGET")
    .filter(F.col("expected_field_name") != "_created_timestamp")  # keep meta out of the list
    .groupBy("dataset_id", "database_name", "table_name", "target_table_fqn")
    .agg(
        F.collect_set("expected_field_name").alias("missing_field_names"),
        F.to_json(F.collect_set("expected_field_name")).alias(
            "missing_field_names_json"
        ),
    )
)

df_regex_rollup = (
    df_regex_audit
    .groupBy("dataset_id", "database_name", "table_name", "target_table_fqn")
    .agg(
        # Row-level count (how many rows are in the table after filtering) – keep as-is
        F.max("row_count").alias("total_rows_scanned"),
        # NEW: total number of field values checked = sum of row_count over all fields
        F.sum("row_count").alias("total_field_values_scanned"),
        # Total number of invalid field values (cells) – keep as-is
        F.sum("invalid_count").alias("total_invalid_rows_across_fields"),
        # NEW: total number of valid field values (cells)
        F.sum("valid_count").alias("total_valid_values_across_fields"),
        F.collect_set(
            F.when(
                (F.col("pattern_error").isNull()) & (F.col("invalid_count") > 0),
                F.col("field_name"),
            )
        ).alias("regex_invalid_fields"),
        F.collect_set(
            F.when(
                F.col("pattern_error").isNotNull(),
                F.col("field_name"),
            )
        ).alias("regex_error_fields"),
    )
    # NEW: invalid_rate = invalid field values / total field values checked (table-level)
    .withColumn(
        "invalid_rate",
        F.when(
            F.col("total_field_values_scanned") > 0,
            F.col("total_invalid_rows_across_fields") / F.col("total_field_values_scanned"),
        ),
    )
    .withColumn(
        "regex_invalid_fields_csv",
        F.when(
            F.size(F.col("regex_invalid_fields")) > 0,
            F.concat_ws(", ", F.col("regex_invalid_fields")),
        ),
    )
    .withColumn(
        "regex_error_fields_csv",
        F.when(
            F.size(F.col("regex_error_fields")) > 0,
            F.concat_ws(", ", F.col("regex_error_fields")),
        ),
    )
    .withColumn(
        "regex_failing_fields",
        F.array_distinct(
            F.concat(
                F.coalesce(
                    F.col("regex_invalid_fields"),
                    F.array().cast("array<string>"),
                ),
                F.coalesce(
                    F.col("regex_error_fields"),
                    F.array().cast("array<string>"),
                ),
            )
        ),
    )
    .withColumn(
        "regex_failing_fields_csv",
        F.when(
            F.size(F.col("regex_failing_fields")) > 0,
            F.concat_ws(", ", F.col("regex_failing_fields")),
        ),
    )
)

# Map<field, [distinct invalids]>
df_invalid_lists = df_regex_audit.withColumn(
    "invalid_values_array",
    F.from_json("invalid_distinct_json", T.ArrayType(T.StringType())),
)

df_invalid_entries = (
    df_invalid_lists
    .where(
        F.col("pattern_error").isNull()
        & (F.col("invalid_count") > 0)
        & (F.size(F.col("invalid_values_array")) > 0)
    )
    .select(
        "dataset_id",
        "database_name",
        "table_name",
        "target_table_fqn",
        F.struct(
            F.col("field_name").alias("key"),
            F.col("invalid_values_array").alias("value"),
        ).alias("entry"),
    )
)

df_invalid_map = (
    df_invalid_entries
    .groupBy("dataset_id", "database_name", "table_name", "target_table_fqn")
    .agg(F.expr("map_from_entries(collect_list(entry))").alias("invalid_values_by_field"))
    .withColumn("invalid_values_by_field_json", F.to_json("invalid_values_by_field"))
)

# -----------------------------
# 7) Final dashboards
# -----------------------------
df_inputs_distinct = (
    df_targets.select(
        "dataset_id", "database_name", "table_name", "target_table_fqn"
    ).dropDuplicates()
)

# Table-level metrics (aggregated per table, as before, plus union stats)
df_table_metrics = (
    df_inputs_distinct.alias("i")
    .join(df_runs.alias("r"), on="dataset_id", how="left")
    .join(
        df_schema_rollup.alias("s"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_expected_counts.alias("ec"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_regex_rollup.alias("q"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_invalid_map.alias("m"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_missing_detail.alias("md"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_union_stats.alias("u"),
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
)

# Field-level view: one row per field_in_source with its expected_field_name and regex
df_field_level = (
    df_expected_mapped
    .join(df_targets, ["dataset_id", "database_name", "table_name"], "inner")
    .select(
        "dataset_id",
        "database_name",
        "table_name",
        "target_table_fqn",
        "field_in_source",
        "expected_field_name",
        "value_format_regex",
    )
    .dropDuplicates(
        ["dataset_id", "database_name", "table_name", "target_table_fqn", "field_in_source", "expected_field_name"]
    )
)

# Combine table-level metrics with field-level rows
# + JOIN per-field regex metrics (row_count, valid_count, invalid_count)
df_dashboard = (
    df_field_level
    .join(
        df_table_metrics,
        on=["dataset_id", "database_name", "table_name", "target_table_fqn"],
        how="left",
    )
    .join(
        df_regex_field,
        on=["dataset_id", "database_name", "table_name", "target_table_fqn", "expected_field_name"],
        how="left",
    )
)

df_dashboard_simple = (
    df_dashboard
    .select(
        F.col("dataset_id"),
        F.col("database_name").alias("source_database"),
        F.col("table_name").alias("source_table"),
        F.col("target_table_fqn").alias("target_table"),
        F.col("total_runs").alias("runs_total"),
        F.col("successful_runs").alias("runs_success"),
        F.col("failed_runs").alias("runs_fail"),
        F.col("schema_rows").alias("num_of_fields_in_trg"),
        F.coalesce(F.col("expected_fields_total"), F.lit(0)).alias(
            "num_of_expected_fields_in_trg"
        ),
        F.col("field_in_source"),
        F.col("expected_field_name"),
        F.col("value_format_regex").alias("valid_regex"),
        F.col("matched_fields").alias("matched_exp_fields_with_trg"),
        F.col("missing_fields").alias("missing_fields"),
        F.col("missing_field_names"),
        F.col("total_rows_scanned").alias("rows_scanned"),
        # Per-field metrics (for each expected_field_name + regex)
        F.col("invalid_count").alias("invalid_field_values_count"),
        F.col("valid_count").alias("valid_field_values_count"),
        F.when(F.col("row_count") > 0, F.col("invalid_count") / F.col("row_count")).alias("invalid_rate"),
        F.col("regex_error_fields").alias("bad_pattern_fields"),
        F.col("regex_invalid_fields").alias("invalid_value_fields"),
        # *** CHANGED: per-row invalid_values_by_field only for this expected_field_name ***
        F.map_filter(                             # <- CHANGED
            F.col("invalid_values_by_field"),
            lambda k, v: k == F.col("expected_field_name")
        ).alias("invalid_values_by_field"),
    )
    .orderBy("dataset_id", "source_database", "source_table", "field_in_source")
)

display(df_dashboard_simple)

# (Optional) show which parameters were applied
print(
    "Parameters -> dataset_id:",
    dataset_id_param,
    "| start_date:",
    start_ts_str,
    "| end_date:",
    end_ts_str,
)


# COMMAND ----------

# ============================
# DQ Dashboard for df_dashboard_simple (tabular, color-coded) — now with missing_field_names
# ============================
import pandas as pd
import numpy as np
from pyspark.sql import functions as F
import json

# ----------------------------
# 1) Pull to pandas + prep
# ----------------------------
pdf = df_dashboard_simple.toPandas().copy()

# Rename valid_field_values_count -> valid_field_cell_count (local to this dashboard)
if "valid_field_values_count" in pdf.columns:
    pdf = pdf.rename(columns={"valid_field_values_count": "valid_field_cell_count"})

num_cols = [
    "runs_total","runs_success","runs_fail",
    "rows_scanned","invalid_field_values_count","valid_field_cell_count",
    "matched_exp_fields_with_trg","missing_fields",
    "num_of_fields_in_trg"
]

for c in num_cols:
    if c in pdf.columns:
        pdf[c] = pd.to_numeric(pdf[c], errors="coerce").fillna(0)

# computed metrics
pdf["success_rate"]    = np.where(
    pdf["runs_total"] > 0,
    pdf["runs_success"] / pdf["runs_total"],
    np.nan
)

# NOTE: invalid_rate is already present in df_dashboard_simple,
# so no recalculation here.
pdf["schema_coverage"] = np.where(
    pdf["num_of_fields_in_trg"] > 0,
    pdf["matched_exp_fields_with_trg"] / pdf["num_of_fields_in_trg"],
    np.nan
)

# alias for display: use the count column but name it invalid_field_cell_count
pdf["invalid_field_cell_count"] = pdf["invalid_field_values_count"]

# compact table label
pdf["table_label"] = (
    pdf.get("dataset_id","").astype(str).fillna("") + " | " +
    pdf.get("source_database","").astype(str).fillna("") + "." +
    pdf.get("source_table","").astype(str).fillna("")
)

# ----------------------------
# 2) Style variables & helpers
# ----------------------------
col_head_style    = [("background-color", "royalblue"), ("font-weight", "bold"),
                     ("color", "white"), ("text-align", "center"), ("border","solid 1px grey")]
row_head_style    = [("display", "none"), ("border","solid 1px grey")]
level_0_style     = [('display', 'none'), ("border","solid 1px grey")]
overall_properties = {'text-align': 'center', 'border':'solid 1px grey'}

backg_style_fail = 'background-color: pink;'
backg_style_pass = 'background-color: palegreen;'
backg_style_warn = 'background-color: orange;'
backg_style_info = 'background-color: #e6f7ff;'  # light blue for info

def cell_background_not_zero_fail(v):   # >0 = fail (pink), 0 = pass (green)
    if v == 0: return backg_style_pass
    if v != "N/A": return backg_style_fail
    return ''

def cell_background_warn(v):             # warn (orange) when >0
    return backg_style_warn if (pd.notna(v) and float(v) > 0) else ''

def cell_background_info_if_pos(v):      # info (blue) when >0
    return backg_style_info if (pd.notna(v) and float(v) > 0) else ''

def bg_success_rate(v):
    if pd.isna(v): return ''
    if v >= 0.95:  return backg_style_pass
    if v >= 0.80:  return backg_style_warn
    return backg_style_fail

def bg_invalid_rate(v):
    if pd.isna(v):         return ''
    if v == 0:             # 0 invalid => green
        return backg_style_pass
    if v <= 0.10:          # any non-zero invalid rate up to 10% => amber
        return backg_style_warn
    return backg_style_fail   # >10% invalid => red

def bg_schema_coverage(v):
    if pd.isna(v): return ''
    if v >= 0.95:  return backg_style_pass
    if v >= 0.80:  return backg_style_warn
    return backg_style_fail

# formatters
def fmt_pct(v):
    return "" if pd.isna(v) else f"{v:.2%}"   # 2 decimal places

def fmt_int(v):
    try: return f"{int(v):,}"
    except Exception: return ""

def _json_maybe(s):
    try:
        return json.loads(s)
    except Exception:
        return None

def fmt_invalid_values_map(v, max_fields=5, max_vals_per_field=3):
    """Pretty-print dict[field] -> [values] or its JSON string."""
    try:
        data = v
        if isinstance(v, str):
            j = _json_maybe(v)
            if isinstance(j, dict):
                data = j
        if not isinstance(data, dict):
            return ""
        parts = []
        for i, (fld, arr) in enumerate(data.items()):
            if i >= max_fields:
                parts.append(f"(+{len(data)-max_fields} more fields)")
                break
            vals = list(arr) if isinstance(arr, (list, tuple, set)) else [arr]
            vals = [str(x) for x in vals]
            more = ""
            if len(vals) > max_vals_per_field:
                more = f" (+{len(vals)-max_vals_per_field} more)"
                vals = vals[:max_vals_per_field]
            parts.append(f"{fld}: [{', '.join(vals)}]{more}")
        s = "; ".join(parts)
        return (s[:800] + "…") if len(s) > 800 else s
    except Exception:
        return ""

def fmt_missing_names(v, max_items=30):
    """Pretty-print list of missing field names (or its JSON string)."""
    try:
        data = v
        if isinstance(v, str):
            j = _json_maybe(v)
            if isinstance(j, (list, tuple, set)):
                data = j
        if isinstance(data, (list, tuple, set)):
            names = [str(x) for x in data]
        elif isinstance(data, str):
            names = [data]
        else:
            return ""
        if len(names) > max_items:
            return ", ".join(names[:max_items]) + f" (+{len(names)-max_items} more)"
        return ", ".join(names)
    except Exception:
        return ""

# ----------------------------
# 3) Re-usable render helpers
# ----------------------------
def _base_style(styler):
    dashboard_table_style = [
        {"selector":"th,col_heading", "props": col_head_style},
        {"selector":".row_heading",   "props": row_head_style},
        {'selector': '.blank.level0', "props": level_0_style},

        # --- Header background overrides ---

        # Lightsalmon headers for:
        # valid_field_cell_count, invalid_field_cell_count, invalid_rate, invalid_values_by_field
        # -> positions col8, col9, col10, col11
        {"selector": "th.col_heading.level0.col8",  "props": [("background-color", "lightsalmon"), ("color", "black")]},
        {"selector": "th.col_heading.level0.col9",  "props": [("background-color", "lightsalmon"), ("color", "black")]},
        {"selector": "th.col_heading.level0.col10", "props": [("background-color", "lightsalmon"), ("color", "black")]},
        {"selector": "th.col_heading.level0.col11", "props": [("background-color", "lightsalmon"), ("color", "black")]},

        # Darker grey headers for:
        # num_of_fields_in_trg, matched_exp_fields_with_trg, schema_coverage, missing_fields,
        # and missing_field_names / missing_field_names_json (last column, col16)
        # -> positions col12, col13, col14, col15, col16
        {"selector": "th.col_heading.level0.col12", "props": [("background-color", "#505050")]},
        {"selector": "th.col_heading.level0.col13", "props": [("background-color", "#505050")]},
        {"selector": "th.col_heading.level0.col14", "props": [("background-color", "#505050")]},
        {"selector": "th.col_heading.level0.col15", "props": [("background-color", "#505050")]},
        {"selector": "th.col_heading.level0.col16", "props": [("background-color", "#505050")]},
    ]
    return (styler
            .set_properties(**overall_properties)
            .set_table_styles(dashboard_table_style)
           )

def create_standard_dashboard_multi(this_df, rules, fmt_map=None, text_cols=None):
    """
    rules: list of tuples (func, list_of_columns)
    fmt_map: dict column->formatter
    text_cols: columns to left-align & wrap
    """
    sty = _base_style(this_df.style)
    if fmt_map:
        sty = sty.format(fmt_map)
    else:
        sty = sty.format(thousands=",", precision=0)
    for func, cols in rules:
        if cols:
            sty = sty.applymap(func, subset=cols)
    if text_cols:
        sty = sty.set_properties(subset=text_cols, **{"text-align":"left", "white-space":"pre-wrap"})
    displayHTML(sty.to_html())

# ----------------------------
# 4) DASHBOARDS (A–C)
# ----------------------------
# A) DATASET RUNS SUMMARY  (fixed: don't sum over tables)
ds_runs = (
    pdf.groupby("dataset_id", dropna=False)
       .agg(
           runs_total   = ("runs_total", "max"),   # dataset-level value repeated per table
           runs_success = ("runs_success", "max"),
           runs_fail    = ("runs_fail", "max"),
       )
       .reset_index()
)

ds_runs["success_rate"] = np.where(
    ds_runs["runs_total"] > 0,
    ds_runs["runs_success"] / ds_runs["runs_total"],
    np.nan
)

ds_runs = ds_runs.sort_values(["success_rate","runs_total"], ascending=[False, False])

create_standard_dashboard_multi(
    this_df = ds_runs[["dataset_id","runs_total","runs_success","runs_fail","success_rate"]],
    rules   = [
        (cell_background_not_zero_fail, ["runs_fail"]),
        (bg_success_rate,               ["success_rate"])
    ],
    fmt_map = {
        "runs_total": fmt_int, "runs_success": fmt_int, "runs_fail": fmt_int,
        "success_rate": fmt_pct
    }
)

# B) TABLE DETAIL (per table health) — includes missing_field_names + field-level info

# Reordered columns to read more naturally
table_cols = [
    "dataset_id","source_database","source_table","target_table",
    "field_in_source","expected_field_name","valid_regex",
    "rows_scanned","valid_field_cell_count","invalid_field_cell_count","invalid_rate","invalid_values_by_field",
    "num_of_fields_in_trg","matched_exp_fields_with_trg","schema_coverage",
    "missing_fields"
]

# include missing field *names* if present
if "missing_field_names" in pdf.columns or "missing_field_names_json" in pdf.columns:
    table_cols.append("missing_field_names" if "missing_field_names" in pdf.columns
                      else "missing_field_names_json")

table_detail = pdf[table_cols].copy()

# Rename the two columns for display only
table_detail = table_detail.rename(columns={
    "valid_field_cell_count": "valid_derived_field_value_count",
    "invalid_field_cell_count": "invalid_derived_field_value_count"
})

# arrange by relevancy: highest rows_scanned first, then field name
table_detail = table_detail.sort_values(
    ["rows_scanned","field_in_source"],
    ascending=[False, True]
)

fmt_map_table = {
    "rows_scanned": fmt_int,
    "invalid_derived_field_value_count": fmt_int,
    "valid_derived_field_value_count": fmt_int,
    "invalid_rate": fmt_pct,
    "num_of_fields_in_trg": fmt_int, "matched_exp_fields_with_trg": fmt_int,
    "schema_coverage": fmt_pct,
    "missing_fields": fmt_int,
    "invalid_values_by_field": fmt_invalid_values_map,  # <-- already present
}

# pretty-print lists of missing field names
if "missing_field_names" in table_detail.columns:
    fmt_map_table["missing_field_names"] = fmt_missing_names
elif "missing_field_names_json" in table_detail.columns:
    fmt_map_table["missing_field_names_json"] = fmt_missing_names

# Text columns to left-align & wrap
text_cols = [c for c in [
    "missing_field_names","missing_field_names_json","invalid_values_by_field"] if c in table_detail.columns]

create_standard_dashboard_multi(
    this_df = table_detail,
    rules   = [
        (bg_invalid_rate,             ["invalid_rate"]),
        (bg_schema_coverage,          ["schema_coverage"]),
        (cell_background_warn,        ["missing_fields"]),
        (cell_background_info_if_pos, ["matched_exp_fields_with_trg"])
    ],
    fmt_map  = fmt_map_table,
    text_cols = text_cols
)

# Legend
displayHTML("""<div style="margin-top:10px;font-size:13px;color:#444">
  <b>Legend:</b>
  <span style="background: palegreen; padding:2px 8px; margin-left:8px; border:1px solid #ccc;">Good / Pass</span>
  <span style="background: orange;   padding:2px 8px; margin-left:8px; border:1px solid #ccc;">Warning</span>
  <span style="background: pink;     padding:2px 8px; margin-left:8px; border:1px solid #ccc;">Fail / Investigate</span>
  <span style="background: #e6f7ff;  padding:2px 8px; margin-left:8px; border:1px solid #ccc;">Info (Matched)</span>
</div>""")
