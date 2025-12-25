# Databricks notebook source
from dsp.udfs.pet_target_utils import fetch_table_config,fetch_table_names_and_fields,validate_pet_dataset,validate_dissemination_dataset,log_event,log_process

# COMMAND ----------

from uuid import uuid4

test_db = "pet"
try:
    test_table = f"{test_db}.ctrl_dataset_config_test"
    spark.createDataFrame(
        [("ds1","stageA",True,"incremental","p1","timestamp_data_table","updated_at",None,None)],
        "dataset_id string, stage string, is_enabled boolean, load_type string, "
        "pet_dataset_id string, incremental_timestamp_method string, "
        "incremental_timestamp_field string, incremental_header_to_tables_link_field string, "
        "last_process_datetime string"
    ).write.mode("overwrite").saveAsTable(test_table)
    
    cfg = fetch_table_config(
        dataset_id="ds1",
        stage="stageA",
        config_table=test_table
    )
    assert cfg is not None
    assert cfg.dataset_id == "ds1"
    assert cfg.load_type == "incremental"
    print("test passed")    
finally:
    spark.sql(f"DROP TABLE IF EXISTS {test_table}")


# COMMAND ----------

# ---- quick test: fetch_table_names_and_fields (happy path) ----
test_db = "pet"
try:
    test_table = f"{test_db}.ctrl_dataset_input_fields_test"

    # Seed test rows
    spark.createDataFrame(
        [
            ("ds1","stageA","db1","t1",1,"a"),
            ("ds1","stageA","db1","t1",2,"b"),
            ("ds1","stageA","db2","t2",1,"x"),
            ("ds1","stageA","db2","t2",2,"y"),
        ],
        "dataset_id string, stage string, database_name string, table_name string, field_id int, field_name string",
    ).write.mode("overwrite").saveAsTable(test_table)

    # Call function under test (override table_name to our temp table)
    tables_map, db_by_table = fetch_table_names_and_fields(       
        dataset_id="ds1",
        stage="stageA",
        input_fields_table=test_table
    )

    # Assertions
    assert tables_map == {"t1": ["a", "b"], "t2": ["x", "y"]}
    assert db_by_table == {"t1": "db1", "t2": "db2"}
    print("fetch_table_names_and_fields test PASSED")
finally:    
    spark.sql(f"DROP TABLE IF EXISTS {test_table}")


# COMMAND ----------


from pyspark.sql import SparkSession

# ---- temp schema & table names ----
test_db = "pet"
cfg_table = f"{test_db}.ctrl_dataset_config_test"
inp_table = f"{test_db}.ctrl_dataset_input_fields_test"

# ---- seed CONFIG rows for all scenarios ----
config_rows = [
    # 1) HAPPY
    ("ds_happy","stageA",True,"incremental","p1","timestamp_data_table","updated_at",None,None),

    # 2) DUPLICATE CONFIG (two rows with same dataset/stage)
    ("ds_dup","stageA",True,"full","p2","timestamp_data_table","ts",None,None),
    ("ds_dup","stageA",True,"full","p2","timestamp_data_table","ts",None,None),

    # 3) DISABLED CONFIG (is_enabled=False -> treated as not found)
    ("ds_disabled","stageA",False,"full","p3","timestamp_data_table","ts",None,None),

    # 4) MISSING REQUIRED CONFIG FIELD (incremental_timestamp_field NULL)
    ("ds_cfg_null","stageA",True,"incremental","p4","timestamp_data_table",None,None,None),

    # 5) NO INPUT FIELDS (present config, zero rows in input table)
    ("ds_no_input","stageA",True,"full","p5","timestamp_data_table","ts",None,None),

    # 6) NULLS in table_name / field_name (input rows will have nulls)
    ("ds_nulls","stageA",True,"full","p6","timestamp_data_table","ts",None,None),

    # 7) DUPLICATE (table_name, field_name) pairs in input
    ("ds_dup_field","stageA",True,"full","p7","timestamp_data_table","ts",None,None),

    # 8) NO (db, table) pairs (both db and table null in input)
    ("ds_no_pairs","stageA",True,"full","p8","timestamp_data_table","ts",None,None),

    # 9) SOURCE DATABASE MISSING
    ("ds_db_missing","stageA",True,"full","p9","timestamp_data_table","ts",None,None),

    # 10) SOURCE TABLE MISSING (db exists, table doesn't)
    ("ds_tbl_missing","stageA",True,"full","p10","timestamp_data_table","ts",None,None),
]

spark.createDataFrame(
    config_rows,
    "dataset_id string, stage string, is_enabled boolean, load_type string, "
    "pet_dataset_id string, incremental_timestamp_method string, "
    "incremental_timestamp_field string, incremental_header_to_tables_link_field string, "
    "last_process_datetime string"
).write.mode("overwrite").saveAsTable(cfg_table)

# ---- seed INPUT FIELDS rows for all scenarios (single table) ----
input_rows = [
    # 1) HAPPY: srcdb.t1 & srcdb.t2 exist
    ("ds_happy","stageA","srcdb","t1",1,"c1"),
    ("ds_happy","stageA","srcdb","t1",2,"c2"),
    ("ds_happy","stageA","srcdb","t2",1,"x"),

    # 2) DUPLICATE CONFIG: have valid inputs (won't be reached due to duplicate)
    ("ds_dup","stageA","dbX","tA",1,"c"),

    # 3) DISABLED CONFIG: inputs present but config disabled (filtered by is_enabled=True)
    ("ds_disabled","stageA","dbY","tB",1,"c"),

    # 4) MISSING REQUIRED CONFIG FIELD: inputs present
    ("ds_cfg_null","stageA","dbZ","tC",1,"c"),

    # 5) NO INPUT FIELDS: intentionally none for ds_no_input

    # 6) NULLS in table_name / field_name
    ("ds_nulls","stageA","dbN",None,1,"c1"),   # table_name null
    ("ds_nulls","stageA","dbN","tN",2,None),   # field_name null

    # 7) DUPLICATE (table_name, field_name)
    ("ds_dup_field","stageA","dbD","tD",1,"col"),
    ("ds_dup_field","stageA","dbD","tD",2,"col"),  # duplicate pair

    # 8) NO (db, table) pairs (both null)
    ("ds_no_pairs","stageA",None,"tNP",1,"c1"),

    # 9) SOURCE DATABASE MISSING
    ("ds_db_missing","stageA","no_such_db","t1",1,"c1"),

    # 10) SOURCE TABLE MISSING (dbA exists but table doesn't)
    ("ds_tbl_missing","stageA","dbA","t_missing",1,"c1"),
]

spark.createDataFrame(
    input_rows,
    "dataset_id string, stage string, database_name string, table_name string, field_id int, field_name string"
).write.mode("overwrite").saveAsTable(inp_table)

# ---- seed SOURCE DATABASES/TABLES used by scenarios ----
# happy path sources
spark.sql("CREATE DATABASE IF NOT EXISTS srcdb")
spark.createDataFrame([("a","b")], "c1 string, c2 string").write.mode("overwrite").saveAsTable("srcdb.t1")
spark.createDataFrame([("y",)],      "x string").write.mode("overwrite").saveAsTable("srcdb.t2")

# table-missing scenario: db exists but the table does NOT
# spark.sql("CREATE DATABASE IF NOT EXISTS dbA")
# DON'T create dbA.t_missing

# db-missing scenario: intentionally do NOT create 'no_such_db'

print("Seed complete for all scenarios")


# COMMAND ----------

# SCENARIO RUNS (asserts)

#from pet.pet_target_utils import validate_pet_dataset  # ensure this is your refactored version with table params

def test_validate_pet_dataset(ds, expect_ok, expect_in_msg=None):
    ok, err, tables = validate_pet_dataset(        
        dataset_id=ds,
        stage="stageA",
        config_table=cfg_table,
        input_fields_table=inp_table
    )
    if expect_ok:
        assert ok is True, f"{ds}: expected ok=True, got err={err}"
        assert err is None
        return tables
    else:
        assert ok is False, f"{ds}: expected failure"
        if expect_in_msg:
            assert expect_in_msg in err.lower(), f"{ds}: message mismatch -> {err}"
        assert tables is None
        return None

# 1) HAPPY
tables = test_validate_pet_dataset("ds_happy", True)
assert tables == ["t1", "t2"]
print("happy path passed")

# 2) DUPLICATE CONFIG
test_validate_pet_dataset("ds_dup", False, "duplicate")
print("duplicate config passed")

# 3) DISABLED CONFIG (filtered by is_enabled=True -> treated as 'not found')
test_validate_pet_dataset("ds_disabled", False, "not found")
print("disabled config passed")

# 4) MISSING REQUIRED CONFIG FIELD
test_validate_pet_dataset("ds_cfg_null", False, "incremental_timestamp_field")
print("missing required config field passed")

# 5) NO INPUT FIELDS
test_validate_pet_dataset("ds_no_input", False, "no input fields")
print("no input fields passed")

# 6) NULLS in table_name / field_name
test_validate_pet_dataset("ds_nulls", False, "missing values")
print("nulls in input fields passed")

# 7) DUPLICATE (table_name, field_name)
test_validate_pet_dataset("ds_dup_field", False, "duplicate field_name values")
print("duplicate field pairs passed")

# 8) NO (db, table) pairs
test_validate_pet_dataset("ds_no_pairs", False, "no (database_name, table_name) pairs found")
print("no (db, table) pairs passed")

# 9) SOURCE DATABASE MISSING
test_validate_pet_dataset("ds_db_missing", False, "source database 'no_such_db' does not exist")
print("missing source database passed")

# 10) SOURCE TABLE MISSING
test_validate_pet_dataset("ds_tbl_missing", False, "does not exist in spark catalog")
print("missing source table passed")

print("all scenarios passed")

spark.sql(f"DROP TABLE IF EXISTS {cfg_table}")
spark.sql(f"DROP TABLE IF EXISTS {inp_table}")
print("cleanup done")


# COMMAND ----------


test_db = "pet"
cfg_table = f"{test_db}.ctrl_dataset_config_test"

# Seed config rows covering all branches that are reachable with current logic
# (Function filters: dataset_id == <id>, stage == 'stageA', is_enabled == True)
config_rows = [
    # 1) HAPPY: all required fields present
    ("ds_ok", "stageA", True,  "p1"),

    # 2) DUPLICATE: two enabled rows for same dataset/stage
    ("ds_dup", "stageA", True,  "p2"),
    ("ds_dup", "stageA", True,  "p2"),

    # 3) NOT FOUND due to is_enabled = False (filtered out → count == 0)
    ("ds_disabled", "stageA", False, "p3"),

    # 4) MISSING REQUIRED FIELD (pet_dataset_id is NULL but row passes filter)
    ("ds_missing_pet", "stageA", True,  None),
]

spark.createDataFrame(
    config_rows,
    "dataset_id string, stage string, is_enabled boolean, pet_dataset_id string"
).withColumn("load_type", F.lit("full")) \
 .withColumn("incremental_timestamp_method", F.lit("timestamp_data_table")) \
 .withColumn("incremental_timestamp_field", F.lit("ts_col")) \
 .withColumn("incremental_header_to_tables_link_field", F.lit(None).cast("string")) \
 .withColumn("last_process_datetime", F.lit(None).cast("string")) \
 .select(
     "dataset_id","stage","is_enabled","load_type","pet_dataset_id",
     "incremental_timestamp_method","incremental_timestamp_field",
     "incremental_header_to_tables_link_field","last_process_datetime"
 ).write.mode("overwrite").saveAsTable(cfg_table)

print("Seeded all scenarios for validate_dissemination_dataset")

# ==== SCENARIO RUNS (ASSERTS) ====

def test_validate_dissemination_dataset(ds, expect_ok, expect_substr=None, config_table_override=None):
    ok, err = validate_dissemination_dataset(
        dataset_id=ds,
        stage="stageA",
        config_table=(config_table_override or cfg_table),
        input_fields_table="pet.ctrl_dataset_input_fields"  # not used by this function
    )
    if expect_ok:
        assert ok is True, f"{ds}: expected ok=True, got err={err}"
        assert err is None
        return
    else:
        assert ok is False, f"{ds}: expected failure"
        if expect_substr:
            assert (err and expect_substr.lower() in err.lower()), f"{ds}: msg mismatch -> {err}"

# 1) HAPPY
test_validate_dissemination_dataset("ds_ok", True)
print("happy path passed")

# 2) DUPLICATE CONFIG
test_validate_dissemination_dataset("ds_dup", False, "duplicate")
print("duplicate config passed")

# 3) NOT FOUND (config exists but disabled → filtered out)
test_validate_dissemination_dataset("ds_disabled", False, "not found")
print("disabled/not found passed")

# 4) MISSING REQUIRED FIELD (pet_dataset_id is NULL)
test_validate_dissemination_dataset("ds_missing_pet", False, "config field 'pet_dataset_id' missing")
print("missing required field passed")

# 5) EXCEPTION PATH (bad table name passed)
test_validate_dissemination_dataset("ds_ok", False, "exception during validation", config_table_override=f"{test_db}.does_not_exist")
print("exception path passed")

print("all validate_dissemination_dataset scenarios passed")

spark.sql(f"DROP TABLE IF EXISTS {cfg_table}")
print("cleanup done")

# COMMAND ----------

from datetime import datetime, timedelta
from uuid import uuid4
from pyspark.sql import functions as F

# ----------------------------------------
# Test schema setup (matches function code)
# ----------------------------------------
test_db = "pet"

event_table = f"{test_db}.log_dataset_event_test"
process_table = f"{test_db}.log_dataset_process_test"

# Event table: process_load_id is STRING, includes event_load_id
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {event_table} (
    process_load_id STRING,
    dataset_id STRING,
    event_name STRING,
    event_duration INT,
    event_start_datetime TIMESTAMP,
    event_end_datetime TIMESTAMP,
    event_status STRING,
    event_message STRING,
    record_count BIGINT,
    event_load_id STRING
  ) USING DELTA
""")

# Process table: includes process_load_id (STRING)
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {process_table} (
    dataset_id STRING,
    source_database_name STRING,
    target_file_name STRING,
    status STRING,
    load_type STRING,
    start_timestamp TIMESTAMP,
    end_timestamp TIMESTAMP,
    last_process_timestamp TIMESTAMP,
    job_run_duration STRING,
    error_message STRING,
    record_count BIGINT,
    process_load_id STRING
  ) USING DELTA
""")

# ----------------------------------------
# Tests for log_event
# ----------------------------------------
def test_log_event(
    *,
    dataset_id: str = "UT_DS",
    event_status: str = "success",
    event_message: str = "unit-test event",
    record_count: int | None = 42,
    start: datetime,
    end: datetime,
):
    """
    Append one event via log_event and assert exactly one matching row was added with correct values.
    Schema and types aligned to function:
      - process_load_id: STRING
      - event_load_id: present and non-empty
    """
    # unique identifiers for the row to write (STRING process_load_id)
    proc_id = str(uuid4())
    ename   = f"UT_EVT_{uuid4().hex[:8]}"

    # count before
    before_cnt = spark.table(event_table).count()

    # call function under test
    log_event(
        process_load_id=proc_id,
        dataset_id=dataset_id,
        event_name=ename,
        event_start_datetime=start,
        event_end_datetime=end,
        event_status=event_status,
        event_message=event_message,
        record_count=record_count,
        event_log_tbl=event_table,
        # event_load_id intentionally omitted to validate auto-generation
    )

    # count after
    after_cnt = spark.table(event_table).count()
    assert after_cnt == before_cnt + 1, f"Row count did not increment: before={before_cnt}, after={after_cnt}"

    # fetch and assert fields
    row = (spark.table(event_table)
           .where((F.col("process_load_id") == proc_id) & (F.col("event_name") == ename))
           .orderBy(F.col("event_end_datetime").desc())
           .limit(1)
           .collect()[0])

    expected_duration = int((end - start).total_seconds())

    assert row.process_load_id == proc_id
    assert row.dataset_id == dataset_id
    assert row.event_name == ename
    assert row.event_status == event_status
    assert row.event_message == event_message
    assert row.record_count == (record_count if record_count is not None else None)
    assert row.event_start_datetime == start
    assert row.event_end_datetime == end
    assert row.event_duration == expected_duration
    assert row.event_load_id is not None and isinstance(row.event_load_id, str) and len(row.event_load_id) > 0

    return row  # for optional inspection


# ----------------------------------------
# Tests for log_process
# ----------------------------------------
def test_log_process(
    *,
    dataset_id: str = "UT_DS",
    source_database_name: str = "UT_SRC",
    target_file_name: str = "file.parquet",
    status: str = "success",
    load_type: str = "incremental",
    start: datetime,
    end: datetime,
    last_process_timestamp: datetime | None = None,
    job_run_duration: str = "00:00:05",
    error_message: str | None = None,
    record_count: int | None = 100,
):
    """
    Append one process record via log_process and assert a matching row was added.
    Ensures STRING process_load_id is provided (function does not auto-generate it).
    """
    # required non-null STRING process_load_id
    proc_id = str(uuid4())

    before_cnt = spark.table(process_table).count()

    log_process(
        dataset_id=dataset_id,
        source_database_name=source_database_name,
        target_file_name=target_file_name,
        status=status,
        load_type=load_type,
        start_timestamp=start,
        end_timestamp=end,
        last_process_timestamp=last_process_timestamp,
        job_run_duration=job_run_duration,
        error_message=error_message,
        record_count=record_count,
        process_log_tbl=process_table,
        process_load_id=proc_id,
    )

    after_cnt = spark.table(process_table).count()
    assert after_cnt == before_cnt + 1, f"Row count did not increment: before={before_cnt}, after={after_cnt}"

    row = (spark.table(process_table)
           .where(F.col("process_load_id") == proc_id)
           .orderBy(F.col("end_timestamp").desc())
           .limit(1)
           .collect()[0])

    assert row.dataset_id == dataset_id
    assert row.source_database_name == source_database_name
    assert row.target_file_name == target_file_name
    assert row.status == status
    assert row.load_type == load_type
    assert row.start_timestamp == start
    assert row.end_timestamp == end
    assert row.last_process_timestamp == last_process_timestamp
    assert row.job_run_duration == job_run_duration
    assert row.error_message == (error_message if error_message is not None else None)
    assert row.record_count == (record_count if record_count is not None else None)
    assert row.process_load_id == proc_id

    return row


# -------------------------
# Event scenarios
# -------------------------

# 1) Happy path (duration = 5s, record_count set)
test_log_event(
    dataset_id="UT_DS",
    event_status="success",
    event_message="happy-path",
    record_count=42,
    start=datetime(2025, 1, 1, 12, 0, 0),
    end=datetime(2025, 1, 1, 12, 0, 5),
)
print("log_event: happy-path passed")

# 2) record_count = None (optional value)
test_log_event(
    dataset_id="UT_DS",
    event_status="success",
    event_message="no-record-count",
    record_count=None,
    start=datetime(2025, 1, 2, 9, 0, 0),
    end=datetime(2025, 1, 2, 9, 0, 10),
)
print("log_event: record_count=None passed")

# 3) zero-duration (start == end)
test_log_event(
    dataset_id="UT_ZERO",
    event_status="failed",
    event_message="zero-duration",
    record_count=0,
    start=datetime(2025, 1, 3, 8, 30, 0),
    end=datetime(2025, 1, 3, 8, 30, 0),
)
print("log_event: zero-duration passed")


# -------------------------
# Process scenarios
# -------------------------

# 1) success path
test_log_process(
    dataset_id="UT_DS",
    source_database_name="UT_SRC",
    target_file_name="out1.parquet",
    status="success",
    load_type="incremental",
    start=datetime(2025, 1, 10, 10, 0, 0),
    end=datetime(2025, 1, 10, 10, 0, 5),
    last_process_timestamp=datetime(2025, 1, 9, 23, 59, 59),
    job_run_duration="00:00:05",
    error_message=None,
    record_count=123,
)
print("log_process: success path passed")

# 2) failure path with error message
test_log_process(
    dataset_id="UT_DS",
    source_database_name="UT_SRC",
    target_file_name="out2.parquet",
    status="failed",
    load_type="full",
    start=datetime(2025, 1, 11, 11, 0, 0),
    end=datetime(2025, 1, 11, 11, 0, 7),
    last_process_timestamp=None,
    job_run_duration="00:00:07",
    error_message="Simulated failure",
    record_count=None,
)
print("log_process: failure path passed")

# 3) record_count zero
test_log_process(
    dataset_id="UT_ZERO",
    source_database_name="UT_SRC",
    target_file_name="out3.parquet",
    status="success",
    load_type="full",
    start=datetime(2025, 1, 12, 12, 0, 0),
    end=datetime(2025, 1, 12, 12, 0, 2),
    last_process_timestamp=None,
    job_run_duration="00:00:02",
    error_message=None,
    record_count=0,
)
print("log_process: record_count=0 passed")

spark.sql(f"DROP TABLE IF EXISTS {event_table}")
spark.sql(f"DROP TABLE IF EXISTS {process_table}")
print("cleaned up temp schema")
