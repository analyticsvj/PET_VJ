# Databricks notebook source
import logging
import os
import sys
from datetime import datetime, date
import time
import boto3
import io
import zipfile
from boto3.s3.transfer import TransferConfig
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    TimestampType,
    IntegerType,
)
from pyspark.sql.utils import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pet.pet_job_utils import log_details, log_info, log_error, log_warning
import json
from typing import Dict, List, Tuple, Optional
from pyspark.sql import functions as F
from dataclasses import dataclass
from uuid import uuid4
from functools import wraps
import numbers

# COMMAND ----------

def validate_pet_dataset(dataset_id: str, stage: str, config_table: str = "pet.ctrl_dataset_config", input_fields_table: str = "pet.ctrl_dataset_input_fields"):
    """
    Validate that the control dataset config and input fields exist and are correct.

    Checks:
      1. Exactly one entry in pet.ctrl_dataset_config for this dataset_id.
      2. Required config columns are not null.
      3. At least one input field in pet.ctrl_dataset_input_fields.
      4. Required input columns exist and have no nulls.
      5. No duplicate (table_name, field_name) pairs.
      6. Each referenced source table exists in the Spark catalog.

    Returns:
      (ok: bool, error_message: str|None, tables: list[str]|None)
    """
    try:
        #Validate ctrl_dataset_config exists and fields populated
        config_df = spark.table(config_table).filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage) & (F.col("is_enabled") == True))      
        count = config_df.count()
        if count == 0:
            error_msg = f"Dataset_id '{dataset_id}' not found in {config_table}."
            log_error(error_msg)
            return False, error_msg, None
        elif count > 1:            
            error_msg = f"Duplicate entries found for Dataset_id '{dataset_id}' in {config_table} (count={count})."
            log_error(error_msg)
            return False, error_msg, None
        
        config_row = config_df.first()
        required_config_fields = [
            "dataset_id", "load_type", "is_enabled",
            "pet_dataset_id", "incremental_timestamp_method",
            "incremental_timestamp_field"]
        
        for field in required_config_fields:
            if not config_row[field]:
                error_msg = f"Config field '{field}' missing or null for dataset_id '{dataset_id}'."
                log_error(error_msg)
                return False, error_msg, None          

        log_info(f"{config_table} validated successfully.")

        #Validate ctrl_dataset_input_fields
        input_fields_df = spark.table(input_fields_table).filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage))
        if input_fields_df.count() == 0:
            error_msg = f"No input fields found in {input_fields_table} table for dataset_id '{dataset_id}'."
            log_error(error_msg)
            return False, error_msg, None

        required_input_columns = ["dataset_id", "table_name", "field_name"]
        if not all(col in input_fields_df.columns for col in required_input_columns):
            error_msg = f"{input_fields_table} missing required columns (dataset_id, table_name, field_name)."
            log_error(error_msg)
            return False, error_msg, None
        
        missing_fields = input_fields_df.filter(
            F.col("table_name").isNull() | F.col("field_name").isNull()
        ).count()
        if missing_fields > 0:
            error_msg = f"Missing values in the 'table_name' or 'field_name' columns for one or more records in {input_fields_table} table for dataset_id '{dataset_id}'."
            log_error(error_msg)
            return False, error_msg, None

        log_info(f"{input_fields_table} validated successfully.")

        duplicate_fields = (input_fields_df
                            .groupBy("table_name", "field_name")
                            .count()
                            .filter(F.col("count") > 1)
                            .count()
                            )

        if duplicate_fields > 0:
            error_msg = f"Duplicate field_name values found within table(s) for dataset_id '{dataset_id}'. Each (table_name, field_name) pair must be unique."
            log_error(error_msg)
            return False, error_msg, None

       
       # Check source databases and tables exist (per-table db from input_fields_df)
        pairs = (input_fields_df
                .select(F.col("database_name").alias("db"), F.col("table_name").alias("tbl"))
                .where(F.col("database_name").isNotNull() & F.col("table_name").isNotNull())
                .distinct()
                .collect()
        )

        if not pairs:
            error_msg = (f"No (database_name, table_name) pairs found in {input_fields_table} "
                        f"for dataset_id='{dataset_id}', stage='{stage}'."
            )
            log_error(error_msg)
            return False, error_msg, None
        
        log_info(f"Verifying source databases and tables exists....")
        for r in pairs:
            db  = r.db
            tbl = r.tbl

            # 1) Check database exists
            db_exists = spark.sql(f"SHOW DATABASES LIKE '{db}'").count() > 0
            if not db_exists:
                error_msg = f"Source database '{db}' does not exist (for table '{tbl}')."
                log_error(error_msg)
                return False, error_msg, None
            

            # 2) Check table exists in that database
            if not spark.catalog.tableExists(f"{db}.{tbl}"):
                error_msg = f"Source table '{db}.{tbl}' does not exist in Spark catalog."
                log_error(error_msg)
                return False, error_msg, None          


        unique_tables = sorted({r.tbl for r in pairs})        

        log_info(f"All validations passed for dataset_id: {dataset_id}")

        return True, None, unique_tables
    
    except Exception as e:        
        error_msg = f"Exception during validation: {e}"
        log_error(error_msg)
        return False, error_msg, None

def validate_dissemination_dataset(dataset_id: str, stage: str, config_table: str = "pet.ctrl_dataset_config", input_fields_table: str = "pet.ctrl_dataset_input_fields"):
    """
    Validate that the control dataset config and input fields exist and are correct.

    Checks:
      1. Exactly one entry in pet.ctrl_dataset_config for this dataset_id.
      2. Required config columns are not null.
      3. At least one input field in pet.ctrl_dataset_input_fields.
      4. Required input columns exist and have no nulls.
      5. No duplicate (table_name, field_name) pairs.
      6. Each referenced source table exists in the Spark catalog.

    Returns:
      (ok: bool, error_message: str|None, tables: list[str]|None)
    """
    try:
        #Validate ctrl_dataset_config exists and fields populated
        config_df = spark.table(config_table).filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage) & (F.col("is_enabled") == True))      
        count = config_df.count()
        if count == 0:
            error_msg = f"Dataset_id '{dataset_id}' not found in {config_table}."
            log_error(error_msg)
            return False, error_msg
        elif count > 1:            
            error_msg = f"Duplicate entries found for Dataset_id '{dataset_id}' in {config_table} table (count={count})."
            log_error(error_msg)
            return False, error_msg
        
        config_row = config_df.first()
        required_config_fields = ["dataset_id","is_enabled","pet_dataset_id","stage"]
        
        for field in required_config_fields:
            if not config_row[field]:
                error_msg = f"Config field '{field}' missing or null for dataset_id '{dataset_id}'."
                log_error(error_msg)
                return False, error_msg         

        log_info(f"{config_table} validated successfully.")

        return True, None
    
    except Exception as e:        
        error_msg = f"Exception during validation: {e}"
        log_error(error_msg)
        return False, error_msg

@dataclass
class TableConfig:
    dataset_id: str
    load_type: str
    is_enabled: bool
    pet_dataset_id: Optional[str] = None
    incremental_timestamp_method: Optional[str] = None
    incremental_timestamp_field: Optional[str] = None
    incremental_header_to_tables_link_field: Optional[str] = None
    last_process_datetime: Optional[str] = None

def fetch_table_config(     
    dataset_id: str,
    stage: str,
    config_table: str = "pet.ctrl_dataset_config"

) -> Optional[TableConfig]:
    """
    Retrieve the control configuration row for a given dataset_id as a TableConfig dataclass.
    config_table is overridable for tests.
    """
    df = (
        spark.table(config_table)
        .filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage))
        .select(
            "dataset_id",
            "load_type",
            "is_enabled",
            "pet_dataset_id",
            "incremental_timestamp_method",
            "incremental_timestamp_field",
            "incremental_header_to_tables_link_field",
            "last_process_datetime",
        )
    )

    cfg_dict = {row["dataset_id"]: row.asDict() for row in df.collect()}
    row_dict = cfg_dict.get(dataset_id)
    if not row_dict:
        return None
    return TableConfig(**row_dict)

def fetch_table_names_and_fields(
    dataset_id: str,
    stage: str,
    input_fields_table: str = "pet.ctrl_dataset_input_fields"
) -> Tuple[Dict[str, List[str]], Dict[str, str]]:
    """
    Returns:
      tables_map:        table_name -> ordered distinct field names
      database_by_table: table_name -> database_name
    """
    df = (
        spark.table(input_fields_table)
             .filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage))
             .select("field_id", "table_name", "field_name", "database_name")
    )

    tables_map: Dict[str, List[str]] = {}
    database_by_table: Dict[str, str] = {}

    for row in df.select("table_name").distinct().collect():
        tbl = row.table_name
        df_tbl = df.filter(F.col("table_name") == tbl)

        # fields ordered by field_id
        names = [r.field_name for r in (
            df_tbl.orderBy("field_id").select("field_name").distinct().collect()
        )]
        if names:
            tables_map[tbl] = names

        # database per table (choose the first distinct if multiple exist)
        db_vals = [r.database_name for r in df_tbl.select("database_name").distinct().collect()]
        if db_vals:
            database_by_table[tbl] = db_vals[0]

    return tables_map, database_by_table

from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

def _qualify(alias: str, path: str) -> str:
    """Quote each path segment and prefix with an alias: header.`a`.`b`"""
    parts = [p.strip() for p in path.split(".")]
    quoted = ".".join(f"`{p}`" for p in parts)
    return f"{alias}.{quoted}"

def fetch_source_table_df(
    source_database_name: str,
    table: str,
    field_names: list,
    load_type: str,
    incremental_timestamp_field: str,
    incremental_timestamp_method: str,
    last_process_datetime: dict = None,
    incr_header_tbl_link: str = None
):
    error_msg = None
    last_process_datetime = last_process_datetime or {}

    if load_type.lower() == "full":
        log_info(f"Running FULL load for table {table}")
        df = spark.table(f"{source_database_name}.{table}")
        return df.select(*[F.col(f).cast("string").alias(f) for f in field_names]), None, None

    # Incremental via timestamp in data table (unchanged)
    if (
        load_type.lower() == "incremental"
        and incremental_timestamp_method.lower() == "timestamp_data_table"
        and incremental_timestamp_field
        and str(incremental_timestamp_field).strip()
    ):
        df = spark.table(f"{source_database_name}.{table}")
        last_ts = last_process_datetime.get(table)
        ts_col = F.col(".".join(f"`{p}`" for p in incremental_timestamp_field.split(".")))  # quotes dotted path
        if last_ts:
            try:
                df = df.filter(ts_col > F.lit(last_ts))
                log_info(f"Filter '{incremental_timestamp_field}' > {last_ts}")
            except Exception as e:
                error_msg = f"Error applying filter: {e}"
                log_warning(error_msg)
                raise
        else:
            log_info(f"No prior timestamp. Full read for {table}")

        max_ts = df.select(F.max(ts_col)).first()[0]
        selected = df.select(*[F.col(f).cast("string").alias(f) for f in field_names])
        return selected, max_ts

    # Incremental via header table join — ALWAYS use header for filter & max
    if (
        load_type.lower() == "incremental"
        and incremental_timestamp_method.lower() == "timestamp_header_table"
    ):
        if not incr_header_tbl_link:
            raise ValueError("Missing header-child link field.")
        header, link = incr_header_tbl_link.split(".", 1)

        hdr_df = spark.table(f"{source_database_name}.{header}").alias("header")
        chd_df = spark.table(f"{source_database_name}.{table}").alias("child")

        # Qualify the join link on both sides to avoid ambiguity
        df = chd_df.join(
            hdr_df,
            F.col(_qualify("child", link)) == F.col(_qualify("header", link)),
            "inner"
        )

        # Build a qualified column for the header timestamp (handles dotted paths)
        header_ts_col = F.col(_qualify("header", incremental_timestamp_field))

        last_ts = last_process_datetime.get(table)
        if last_ts:
            try:
                df = df.filter(header_ts_col > F.lit(last_ts))
                log_info(f"{table}:filter on HEADER '{incremental_timestamp_field}' > {last_ts}")
            except Exception as e:
                error_msg = f"Error applying join filter: {e}"
                log_warning(error_msg)
                raise
        else:
            log_info(f"No prior timestamp. Full join read for {table}")

        # Take max on the HEADER column to avoid ambiguity
        max_ts = df.select(F.max(header_ts_col)).first()[0]

        # Validate required fields exist in child table (exact names)
        missing = [c for c in field_names if c not in chd_df.columns]
        if missing:
            raise AnalysisException(f"Requested columns not found in child table '{table}': {missing}")

        selected = df.select(*[F.col(f"child.`{c}`").cast("string").alias(c) for c in field_names])
        return selected, max_ts

    msg = "Configuration did not match any extraction mode."
    log_info(msg)
    return False, None


def write_table_to_parquet(selected_df, raw_bucket: str, bucket_path: str, write_path: str, table: str) -> str:
    """
    Write the given DataFrame to a Parquet file in S3 under:
      s3://<raw_bucket>/<bucket_path>/<write_path>/<table>.parquet
    Returns the full S3 path.
    """
    file_name = f"{table}.parquet"
    fullpath = os.path.join(raw_bucket, bucket_path, write_path, file_name)
    selected_df.write.mode("overwrite").parquet(fullpath)
    logging.info(f"Written {file_name} to {fullpath}")
    return fullpath

def log_event(
    process_load_id: str,
    dataset_id: str,
    event_name: str,
    event_start_datetime: datetime,
    event_end_datetime: datetime,
    event_status: str,
    event_message: str,
    record_count: int = None,
    event_log_tbl: str = "pet.log_dataset_event",
    event_load_id: Optional[str] = None,
):
    """
    Append a single event record to the pet.log_dataset_event table,
    using an explicit schema for consistent column types.
    """
    duration = int((event_end_datetime - event_start_datetime).total_seconds())
    event_load_id = event_load_id or str(uuid4())
    
    schema = StructType([
        StructField("process_load_id", StringType(), False),
        StructField("dataset_id", StringType(), False),
        StructField("event_name", StringType(), False),
        StructField("event_duration", IntegerType(), True),
        StructField("event_start_datetime", TimestampType(), True),
        StructField("event_end_datetime", TimestampType(), True),
        StructField("event_status", StringType(), True),
        StructField("event_message", StringType(), True),
        StructField("record_count", LongType(), True),
        StructField("event_load_id", StringType(), False),
    ])
    row = {
        "process_load_id": process_load_id,
        "dataset_id": dataset_id,
        "event_name": event_name,
        "event_duration": duration,
        "event_start_datetime": event_start_datetime,
        "event_end_datetime": event_end_datetime,
        "event_status": event_status,
        "event_message": event_message,
        "record_count": record_count,
        "event_load_id": event_load_id
    }
    df = spark.createDataFrame([row], schema=schema)
    df.write.mode("append").saveAsTable(event_log_tbl)

def log_process(
    dataset_id: str,
    source_database_name: str,
    target_file_name: str,
    status: str,
    load_type: str,
    start_timestamp: datetime,
    end_timestamp: datetime,
    last_process_timestamp: datetime,
    job_run_duration: str,
    error_message: str,
    record_count: int = None,
    process_log_tbl: str = "pet.log_dataset_process",
    process_load_id: Optional[str] = None
):
    """
    Append a single process summary record to the pet.log_dataset_process table,
    with explicit schema for consistency.
    """
    schema = StructType([
        StructField("dataset_id", StringType(), False),
        StructField("source_database_name", StringType(), False),
        StructField("target_file_name", StringType(), False),
        StructField("status", StringType(), True),
        StructField("load_type", StringType(), False),
        StructField("start_timestamp", TimestampType(), True),
        StructField("end_timestamp", TimestampType(), True),
        StructField("last_process_timestamp", TimestampType(), True),
        StructField("job_run_duration", StringType(), True),
        StructField("error_message", StringType(), True),
        StructField("record_count", LongType(), True),
        StructField("process_load_id", StringType(), False),
    ])
    row = {
        "dataset_id": dataset_id,
        "source_database_name": source_database_name,
        "target_file_name": target_file_name,
        "status": status,
        "load_type": load_type,
        "start_timestamp": start_timestamp,
        "end_timestamp": end_timestamp,
        "last_process_timestamp": last_process_timestamp,
        "job_run_duration": job_run_duration,
        "error_message": error_message,
        "record_count": record_count,
        "process_load_id": process_load_id
    }
    df = spark.createDataFrame([row], schema=schema)
    df.write.mode("append").saveAsTable(process_log_tbl)

def zip_files_to_bucket(
    bucket: str,
    prefix: str,
    write_path: str,
    s3_client=None,
    zip_to_s3: bool = False,
    cust_domain_param: dict = None
) -> None:
    """
    Zip files from an S3 source folder and save a local copy.
    Optionally upload the zip to S3 using multipart upload (to support >5 GB).

    Args:
        bucket (str):     The S3 bucket name.
        prefix (str):     The top-level folder (e.g. 'historical').
        write_path (str): The folder path segment under the prefix.
        s3_client:        Optional boto3 S3 client.
        zip_to_s3 (bool): If True, upload the zip to S3; otherwise skip upload.
    """
    if s3_client is None:
        s3_client = boto3.client("s3")

    source_folder = f"{prefix}/{write_path}/"
    zip_output_key = f"{prefix}/tmp/{write_path}.zip"
    local_zip_path = f"{write_path}.zip"

    log_info(f"Zipping contents from s3://{bucket}/{source_folder}")

    # 1) List all non-folder objects under the source prefix
    paginator = s3_client.get_paginator("list_objects_v2")
    objects_to_zip = []
    for page in paginator.paginate(Bucket=bucket, Prefix=source_folder):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith("/"):
                objects_to_zip.append(key)

    if not objects_to_zip:
        log_warning(f"No files found to zip.")
        return

    # 2) Stream-zip directly to a file on disk, with logging per chunk
    with zipfile.ZipFile(local_zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
        for key in objects_to_zip:
            relative_name = key[len(source_folder):]
            zi = zipfile.ZipInfo(relative_name)
            with zipf.open(zi, "w") as dest:
                body = s3_client.get_object(Bucket=bucket, Key=key)["Body"]
                for idx, chunk in enumerate(iter(lambda: body.read(1024 * 1024), b""), start=1):
                    dest.write(chunk)
                    log_info(f"Wrote chunk {idx} ({len(chunk)} bytes) for '{relative_name}'")

    log_info(f"Saved local copy to {local_zip_path}")

      # INSERT block to inject parameter.json if requested
    if cust_domain_param is not None:
        param_filename = "parameters.json"
        # 1) write JSON to disk
        with open(param_filename, "w") as pf:
            json.dump(cust_domain_param, pf, indent=2)
        # 2) append into the ZIP at its root
        with zipfile.ZipFile(local_zip_path, mode="a", compression=zipfile.ZIP_DEFLATED) as zipf:
            zipf.write(param_filename, arcname=param_filename)
        log_info(f"Injected {param_filename} into {local_zip_path}")
        # 3) (optional) os.remove(param_filename)


    # 3) Optionally upload via multipart (for >5 GB)
    if zip_to_s3:
        config = TransferConfig(
            multipart_threshold=5 * 1024 * 1024 * 1024,   # 5 GB
            multipart_chunksize=100 * 1024 * 1024,        # 100 MB per part
            use_threads=True
        )
        extra_args = {"ContentType": "application/zip"}

        s3_client.upload_file(
            Filename=local_zip_path,
            Bucket=bucket,
            Key=zip_output_key,
            ExtraArgs=extra_args,
            Config=config
        )
        log_info(f"Uploaded zip to s3://{bucket}/{zip_output_key}")
    else:
        log_info(f"Skipping upload to S3 (zip_to_s3=False)")

def s3_streaming_unzip_deid(
    source_bucket: str,
    source_key: str,
    destination_bucket: str,
    destination_prefix: str
) -> dict:
    """
    Stream a .zip file from S3, upload its contents to S3 (without adding an extra
    ZIP-basename folder), and return mapping of table_name -> folder path.
    """
    try:
        s3 = boto3.client("s3")

        # 1) Stream the ZIP file from S3 into memory
        zip_obj = s3.get_object(Bucket=source_bucket, Key=source_key)
        buffer = io.BytesIO(zip_obj['Body'].read())

        # Write directly to the requested destination_prefix (no extra folder)
        base_prefix = destination_prefix

        with zipfile.ZipFile(buffer) as z:
            # Detect a single common root folder inside the zip and strip it
            root_folders = {name.split("/")[0] for name in z.namelist() if "/" in name}
            common_root = root_folders.pop() if len(root_folders) == 1 else None

            for zip_path in z.namelist():
                if zip_path.endswith("/"):
                    continue  # skip directories

                # Remove the common root if present
                relative_path = zip_path
                if common_root and zip_path.startswith(common_root + "/"):
                    relative_path = zip_path[len(common_root) + 1:]

                # Final S3 key
                dest_key = f"{base_prefix}/{relative_path}"

                with z.open(zip_path) as file_obj:
                    s3.upload_fileobj(file_obj, destination_bucket, dest_key)

        # 2) Collect top-level Spark-style parquet "folders" under base_prefix
        #    (expects <table>_deid.parquet/part-... structure)
        paginator = s3.get_paginator("list_objects_v2")
        seen_folders = set()
        table_paths = {}

        for page in paginator.paginate(Bucket=destination_bucket, Prefix=base_prefix + "/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]

                # Get first path segment after base_prefix
                rel = key[len(base_prefix)+1:] if key.startswith(base_prefix + "/") else key
                parts = rel.split("/", 1)

                # Only consider folder-style parquet datasets: <table>_deid.parquet/...
                if len(parts) > 1:
                    top = parts[0]
                    if top not in seen_folders:
                        seen_folders.add(top)
                        if top.endswith("_deid.parquet"):
                            table_name = top[:-len("_deid.parquet")]
                            table_paths[table_name] = f"s3://{destination_bucket}/{base_prefix}/{top}"

        return table_paths

    except Exception as e:
        raise Exception(f"Failed to unzip and upload: {str(e)}")


# def process_and_update_tables(
#     dataset_id: str,
#     process_load_id: str,
#     table_paths: dict,          # {table_name: s3_path}
#     src_db_name: dict,
#     stage: str,
#     max_ts_map: dict = None     # optional {table_name: timestamp}
# ):
#     """
#     Reads each table's de-identified parquet from S3, writes into target table,
#     and updates ctrl_dataset_config.last_process_datetime.
#     """
#     # Collect only the tables updated in this run -> {table: ts}
#     updated_ts = {}

#     for table, s3_read_path in table_paths.items():
#         log_info(f"Reading table '{table}' from {s3_read_path}")
#         try:
#             # 1) Read parquet
#             final_df = spark.read.parquet(s3_read_path)
#             record_count = final_df.count()
#             log_info(f"Loaded {record_count} rows for {table}")

#             # 2) Write to target table
#             source_database_name = src_db_name.get(table)
#             if not source_database_name:
#                 raise ValueError(f"No source database_name found for table '{table}'")
#             target_table = f"pet.{source_database_name}_{table}"

#             try:
#                 spark.table(target_table)
#                 table_exists = True
#             except AnalysisException:
#                 table_exists = False

#             if not table_exists:
#                 log_info(f"Creating new table {target_table}")
#                 final_df.write.mode("overwrite").saveAsTable(target_table)
#             else:
#                 log_info(f"Appending to existing table {target_table}")
#                 final_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target_table)

#             # 3) Track last_process_datetime if provided
#             if max_ts_map and table in max_ts_map and max_ts_map[table] is not None:
#                 ts_val = max_ts_map[table]
#                 updated_ts[table] = ts_val
#                 log_info(f"Prepared last_process_datetime for {table} = {ts_val}")

#         except Exception as e:
#             log_error(f"Failed processing table {table}: {e}")
#             raise

#     # 4) Update ctrl_dataset_config with MERGED timestamp map (existing + updated_ts)
#     if updated_ts:
#         try:
#             # Read existing map for this dataset/stage (may be None)
#             cfg_rows = (
#                 spark.table("pet.ctrl_dataset_config")
#                      .filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage))
#                      .select("last_process_datetime")
#                      .limit(1)
#                      .collect()
#             )
#             existing_map = dict(cfg_rows[0]["last_process_datetime"]) if (cfg_rows and cfg_rows[0]["last_process_datetime"] is not None) else {}

#             # Merge: keep unchanged keys for tables not processed; update/insert the ones we did process
#             merged_map = {**existing_map, **updated_ts}

#             # Build SQL map literal: map('tbl1', TIMESTAMP('...'), 'tbl2', TIMESTAMP('...'), ...)
#             def _ts_str(v):
#                 return v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, (datetime, date)) else str(v)

#             pairs = ", ".join([f"'{k}', TIMESTAMP('{_ts_str(v)}')" for k, v in merged_map.items()])
#             map_expr = f"map({pairs})" if pairs else "map()"

#             update_sql = f"""
#                 UPDATE pet.ctrl_dataset_config
#                 SET last_process_datetime = {map_expr}
#                 WHERE dataset_id = '{dataset_id}' AND stage = '{stage}'
#             """
#             spark.sql(update_sql)
#             log_info(f"Updated last_process_datetime with: {merged_map}")
#         except Exception as e:
#             log_warning(f"Failed to update last_process_datetime: {e}")
#             raise

#     return True

def process_and_update_tables(
    dataset_id: str,
    process_load_id: str,
    table_paths: dict,          # {table_name: s3_path}
    src_db_name: dict,
    stage: str,
    max_ts_map: dict = None     # optional {table_name: timestamp}
):
    """
    Reads each table's de-identified parquet from S3, writes into target table,
    and updates ctrl_dataset_config.last_process_datetime.
    """
    # Collect only the tables updated in this run -> {table: ts}
    updated_ts = {}

    for table, s3_read_path in table_paths.items():
        log_info(f"Reading table '{table}' from {s3_read_path}")
        try:
            # 1) Read parquet
            final_df = spark.read.parquet(s3_read_path)
            record_count = final_df.count()
            log_info(f"Loaded {record_count} rows for {table}")

            # 2) Write to target table
            source_database_name = src_db_name.get(table)
            if not source_database_name:
                raise ValueError(f"No source database_name found for table '{table}'")
            target_table = f"pet.{source_database_name}_{table}"

            try:
                spark.table(target_table)
                table_exists = True
            except AnalysisException:
                table_exists = False

            if not table_exists:
                log_info(f"Creating new table {target_table}")
                final_df.write.mode("overwrite").saveAsTable(target_table)
            else:
                log_info(f"Appending to existing table {target_table}")
                final_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target_table)

            # 3) Track last_process_datetime if provided
            if max_ts_map and table in max_ts_map and max_ts_map[table] is not None:
                ts_val = max_ts_map[table]
                updated_ts[table] = ts_val
                log_info(f"Prepared last_process_datetime for {table} = {ts_val}")

        except Exception as e:
            log_error(f"Failed processing table {table}: {e}")
            raise

    # 4) Update ctrl_dataset_config with MERGED timestamp map (existing + updated_ts)
    if updated_ts:
        try:
            # Read existing map for this dataset/stage (may be None)
            cfg_rows = (
                spark.table("pet.ctrl_dataset_config")
                     .filter((F.col("dataset_id") == dataset_id) & (F.col("stage") == stage))
                     .select("last_process_datetime")
                     .limit(1)
                     .collect()
            )
            existing_map = dict(cfg_rows[0]["last_process_datetime"]) if (cfg_rows and cfg_rows[0]["last_process_datetime"] is not None) else {}

            # Merge: keep unchanged keys for tables not processed; update/insert the ones we did process
            merged_map = {**existing_map, **updated_ts}

            # Build SQL map literal: map('tbl1', TIMESTAMP('...'), 'tbl2', TIMESTAMP('...'), ...)
            def _ts_str(v):
                return v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, (datetime, date)) else str(v)

            pairs = ", ".join([f"'{k}', TIMESTAMP('{_ts_str(v)}')" for k, v in merged_map.items()])
            map_expr = f"map({pairs})" if pairs else "map()"

            update_sql = f"""
                UPDATE pet.ctrl_dataset_config
                SET last_process_datetime = {map_expr}
                WHERE dataset_id = '{dataset_id}' AND stage = '{stage}'
            """
            spark.sql(update_sql)
            log_info(f"Updated last_process_datetime with: {merged_map}")
        except Exception as e:
            log_warning(f"Failed to update last_process_datetime: {e}")
            raise

    return True

def read_deid_parquet_from_s3(
    dataset_id: str,
    process_load_id: str,
    s3_read_path: str
):
    return spark.read.parquet(s3_read_path)

def log_event_decorator(event_name: str,
                        dataset_id_arg: str = "dataset_id",
                        process_load_id_arg: str = "process_load_id",
                        include_table: bool = False,          # <-- NEW
                        table_arg: str = "table"):             # <-- NEW
    """
    Decorator that logs an event around a function call using `log_event`.

    - Detects 'soft failures' when a function returns (False, "<error>", ...)
    - Safely computes record_count only when a Spark DataFrame is returned
      (either directly or as the first element of a tuple)
    - Extracts dataset_id and process_load_id from kwargs or positional args
    - Optionally includes table name in event messages when include_table=True
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            event_start = datetime.now()
            event_status = "success"
            event_message = ""
            record_count = None

            # Resolve dataset_id from kwargs or positional args
            dataset_id = kwargs.get(dataset_id_arg, None)
            if dataset_id is None:
                for name, val in zip(func.__code__.co_varnames, args):
                    if name == dataset_id_arg:
                        dataset_id = val
                        break

            # Resolve process_load_id from kwargs or positional args
            process_load_id = kwargs.get(process_load_id_arg, None)
            if process_load_id is None:
                for name, val in zip(func.__code__.co_varnames, args):
                    if name == process_load_id_arg:
                        process_load_id = val
                        break

            # Resolve table name only if requested
            table_name = None
            if include_table:
                table_name = kwargs.get(table_arg, None)
                if table_name is None:
                    for name, val in zip(func.__code__.co_varnames, args):
                        if name == table_arg:
                            table_name = val
                            break

            def _suffix(msg: str) -> str:
                return f"{msg} for table '{table_name}'" if (include_table and table_name) else msg

            try:
                result = func(*args, **kwargs)

                # Soft-failure handling: function returns (False, "<error>", ...)
                if isinstance(result, tuple) and len(result) >= 2 and isinstance(result[0], bool):
                    if result[0] is False:
                        event_status = "failed"
                        event_message = _suffix(f"{event_name} failed") + f": {str(result[1])}"
                    else:
                        event_message = _suffix(f"{event_name} completed successfully")
                else:
                    event_message = _suffix(f"{event_name} completed successfully")

                # Safely compute record_count only for Spark DataFrames
                if isinstance(result, tuple) and len(result) >= 1 and isinstance(result[0], DataFrame):
                    record_count = result[0].count()
                elif isinstance(result, DataFrame):
                    record_count = result.count()

                return result

            except Exception as e:
                event_status = "failed"
                event_message = _suffix(f"{event_name} failed") + f": {str(e)}"
                raise

            finally:
                event_end = datetime.now()
                safe_process_load_id = process_load_id or str(uuid4())
                log_event(
                    process_load_id=safe_process_load_id,
                    dataset_id=dataset_id,
                    event_name=event_name,
                    event_start_datetime=event_start,
                    event_end_datetime=event_end,
                    event_status=event_status,
                    event_message=event_message,
                    record_count=record_count
                )
        return wrapper
    return decorator


def log_process_decorator(
    dataset_id_arg: str = "dataset_id",
    process_load_id_arg: str = "process_load_id",
    source_db_arg: str = "source_database_name",
    target_file_name_arg: str = "target_file_name",
    load_type_arg: str = "load_type",
    record_count_arg: str = "record_count",
):
    """
    Decorator that appends a row to pet.log_dataset_process after the wrapped function runs.

    How fields are resolved (in this order):
      - dataset_id:      kwargs[dataset_id_arg] -> positional arg by name -> ERROR if missing
      - process_load_id: kwargs[process_load_id_arg] -> positional -> fallback UUID
      - source_database_name: kwargs[source_db_arg] -> positional -> "N/A"
      - target_file_name:     kwargs[target_file_name_arg] -> positional -> "N/A"
      - load_type:            kwargs[load_type_arg] -> positional -> "N/A"
      - record_count:         kwargs[record_count_arg] -> inferred from return (DataFrame) -> None

    Status & message:
      - If function raises: status="failed", error_message=str(exc)
      - If function returns tuple like (False, "msg", ...): status="failed", error_message="msg"
      - If function returns dict with 'status'/'error_message': those override status/message
      - Otherwise: status="success"
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            start_timestamp = datetime.now()
            status = "success"
            error_message = None
            inferred_record_count = None

            # Map positional args to parameter names
            arg_names = func.__code__.co_varnames[:func.__code__.co_argcount]
            posargs = dict(zip(arg_names, args))

            # Required: dataset_id (fail fast if missing)
            dataset_id = kwargs.get(dataset_id_arg, posargs.get(dataset_id_arg))
            if dataset_id is None:
                raise ValueError(
                    f"log_process_decorator could not resolve required '{dataset_id_arg}'. "
                    f"Pass it as a named argument or ensure it is a parameter of the wrapped function."
                )

            # Required (non-null for table): process_load_id (fallback UUID ok)
            process_load_id = kwargs.get(process_load_id_arg, posargs.get(process_load_id_arg)) or str(uuid4())

            # Optional context with sensible defaults
            source_database_name = kwargs.get(source_db_arg, posargs.get(source_db_arg, "N/A"))
            target_file_name     = kwargs.get(target_file_name_arg, posargs.get(target_file_name_arg, "N/A"))
            load_type            = kwargs.get(load_type_arg, posargs.get(load_type_arg, "N/A"))

            # record_count may be provided explicitly
            explicit_record_count = kwargs.get(record_count_arg, posargs.get(record_count_arg, None))

            try:
                result = func(*args, **kwargs)

                # Soft-failure patterns:
                #  - (ok: bool, err: str|None, ...)
                if isinstance(result, tuple) and len(result) >= 2 and isinstance(result[0], bool):
                    ok, err = result[0], result[1]
                    if ok is False:
                        status = "failed"
                        error_message = "" if err is None else str(err)

                #  - dict with 'status' and/or 'error_message'
                if isinstance(result, dict):
                    if "status" in result and isinstance(result["status"], str):
                        status = result["status"]
                    if "error_message" in result and result["error_message"]:
                        error_message = str(result["error_message"])
                    # Allow result to override optional context if present
                    source_database_name = result.get("source_database_name", source_database_name)
                    target_file_name     = result.get("target_file_name", target_file_name)
                    load_type            = result.get("load_type", load_type)

                # Infer record_count if not explicitly provided
                if explicit_record_count is not None:
                    inferred_record_count = explicit_record_count
                else:
                    if isinstance(result, DataFrame):
                        inferred_record_count = result.count()
                    elif isinstance(result, tuple) and len(result) > 0 and isinstance(result[0], DataFrame):
                        inferred_record_count = result[0].count()
                    elif isinstance(result, numbers.Integral):
                        inferred_record_count = int(result)

                return result

            except Exception as e:
                status = "failed"
                error_message = str(e)
                raise

            finally:
                end_timestamp = datetime.now()
                job_run_duration = str(end_timestamp - start_timestamp)
                last_process_timestamp = end_timestamp

                # Call your existing log_process exactly as defined
                log_process(
                    dataset_id=dataset_id,
                    source_database_name=source_database_name,
                    target_file_name=target_file_name,
                    status=status,
                    load_type=load_type,
                    start_timestamp=start_timestamp,
                    end_timestamp=end_timestamp,
                    last_process_timestamp=last_process_timestamp,
                    job_run_duration=job_run_duration,
                    error_message=error_message,
                    record_count=inferred_record_count,
                    process_load_id=process_load_id,
                    # process_log_tbl: keep default
                )

        return wrapper
    return decorator

# -----------------------------
# Event-wrapped helper functions
# -----------------------------

@log_event_decorator("validate_pet_domain0_transformation_dataset")
def _wrapped_validate_pet_dataset(dataset_id: str, stage: str, process_load_id: str):
    """
    Event-wrapped call to `validate_pet_dataset`.

    Args:
        dataset_id (str): PET dataset identifier.
        stage (str): Pipeline stage (e.g., "Domain-0-Transformation").
        process_load_id (str): Correlation id for logging.

    Returns:
        tuple: Whatever `validate_pet_dataset` returns, typically
        (ok: bool, error_message: Optional[str], tables: Optional[list[str]]).
    """

    return validate_pet_dataset(dataset_id, stage)

@log_event_decorator("validate_pet_dissemination_dataset")
def _wrapped_validate_dissemination_dataset(dataset_id: str, stage: str, process_load_id: str):    
    """
    Event-wrapped call to `validate_dissemination_dataset`.
    Args:
        dataset_id (str): PET dataset identifier.
        stage (str): Pipeline stage (e.g., "Data-Provisioning").
        process_load_id (str): Correlation id for logging.

    Returns:
        tuple: Whatever `validate_dissemination_dataset` returns, typically
        (ok: bool, error_message: Optional[str]).
    """
    return validate_dissemination_dataset(dataset_id=dataset_id, stage=stage)    

@log_event_decorator("fetch_table_config")
def _wrapped_fetch_table_config(dataset_id: str, stage: str, process_load_id: str):
    """
    Event-wrapped call to `fetch_table_config`.

    Args:
        dataset_id (str): PET dataset identifier.
        stage (str): Pipeline stage used to filter config.
        process_load_id (str): Correlation id for logging.

    Returns:
        Optional[TableConfig]: Parsed configuration row or None if not found.
    """
    # Returns the same dataclass/None as original function
    return fetch_table_config(dataset_id, stage)

@log_event_decorator("fetch_table_names_and_fields")
def _wrapped_fetch_table_names_and_fields(dataset_id: str, stage: str, process_load_id: str):
    """
    Event-wrapped call to `fetch_table_names_and_fields`.

    Args:
        dataset_id (str): PET dataset identifier.
        stage (str): Pipeline stage used to filter input fields.
        process_load_id (str): Correlation id for logging.

    Returns:
        Tuple[Dict[str, List[str]], Dict[str, str]]:
            - tables_map: table_name -> ordered distinct field names
            - database_by_table: table_name -> database_name
    """

    # Returns (table_fields, database_by_table)
    return fetch_table_names_and_fields(dataset_id, stage)

@log_event_decorator("fetch_source_table_df", include_table=True)
def _wrapped_fetch_source_table_df(
    *,  # keyword-only helps ensure 'table' is in kwargs
    dataset_id: str,
    process_load_id: str,
    source_database_name: str,
    table: str,
    field_names: list,
    load_type: str,
    incr_ts_field: str,
    last_process_ts: dict,
    incr_ts_method: str,
    incr_header_tbl_link: str
):
    """
    Event-wrapped call to `fetch_source_table_df` for a single table, with table
    name included in event logs.

    Keyword Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        source_database_name (str): Source database name.
        table (str): Source table name.
        field_names (list): Columns to project (strings).
        load_type (str): "full" or "incremental".
        incr_ts_field (str): Incremental timestamp column (when applicable).
        last_process_ts (dict): Map of table -> last processed timestamp.
        incr_ts_method (str): "timestamp_data_table" or "timestamp_header_table".
        incr_header_tbl_link (str): "<header_table>.<link_field>" when joining header.

    Returns:
        Tuple[DataFrame, Optional[Any]] or Tuple[bool, None]:
            - (selected_df, max_ts) on success (max_ts may be None for full loads);
            - (False, None) when configuration does not match any extraction mode.

    Raises:
        Exception: Propagates any read/join/filter errors from `fetch_source_table_df`.
    """

    return fetch_source_table_df(
        source_database_name=source_database_name,
        table=table,
        field_names=field_names,
        load_type=load_type,
        incremental_timestamp_field=incr_ts_field,
        last_process_datetime=last_process_ts,
        incremental_timestamp_method=incr_ts_method,
        incr_header_tbl_link=incr_header_tbl_link
    )

@log_event_decorator(event_name="wait_for_s3_path")
def _wrapped_wait_for_s3_path(bucket_name: str, path_prefix: str, max_retries: int, wait_time: int, dataset_id: str, process_load_id: str):
    """
    Event-wrapped call to `wait_for_s3_path` that polls S3 for a file/key.

    Args:
        bucket_name (str): S3 bucket to check.
        path_prefix (str): Full key or prefix to wait for.
        max_retries (int): Maximum polling attempts.
        wait_time (int): Seconds to sleep between attempts.
        dataset_id (str): PET dataset identifier (for logging).
        process_load_id (str): Correlation id for logging.

    Returns:
        bool: True if the object was found within the retry window; otherwise False.
    """

    return wait_for_s3_path(
        bucket_name=bucket_name,
        path_prefix=path_prefix,
        max_retries=max_retries,
        wait_time=wait_time
    )

@log_event_decorator("write_table_to_parquet", include_table=True)
def _wrapped_write_table_to_parquet(
    *,
    dataset_id: str,
    process_load_id: str,
    selected_df,
    RAW_BUCKET: str,
    BUCKET_PATH: str,
    WRITE_PATH: str,
    table: str
):
    """
    Event-wrapped call to `write_table_to_parquet` that writes one table’s DataFrame
    to S3 as Parquet.

    Keyword Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        selected_df (DataFrame): Data to write.
        RAW_BUCKET (str): S3 URL like "s3://<bucket>".
        BUCKET_PATH (str): Key prefix under the bucket (e.g., "pet/<dataset_id>").
        WRITE_PATH (str): Run-specific folder name.
        table (str): Table name (used in the file name).

    Returns:
        str: The full S3 path that was written.
    """

    return write_table_to_parquet(selected_df, RAW_BUCKET, BUCKET_PATH, WRITE_PATH, table)

@log_event_decorator("zip_to_bucket")
def _wrapped_zip_files_to_bucket(
    *,
    dataset_id: str,
    process_load_id: str,
    BUCKET: str,
    BUCKET_PATH: str,
    WRITE_PATH: str,
    customer_domain_id: str = None
):
    """
    Event-wrapped call to `zip_files_to_bucket` that zips run outputs and optionally
    injects a parameters.json with the customer domain id.

    Keyword Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        BUCKET (str): Target S3 bucket name.
        BUCKET_PATH (str): Root prefix under the bucket.
        WRITE_PATH (str): Run-specific folder name to zip.
        customer_domain_id (Optional[str]): If provided, embedded into parameters.json.

    Returns:
        None
    """

    # Build param.json payload only when a valid ID is provided
    param = None
    if isinstance(customer_domain_id, str) and customer_domain_id.strip():
        param = {"key": {"customerDomainID": customer_domain_id}}

    return zip_files_to_bucket(
        BUCKET, BUCKET_PATH, WRITE_PATH,
        zip_to_s3=True,
        cust_domain_param=param   # None => no parameter.json injected
    )


@log_event_decorator("unzip_and_upload_treated_response")
def _wrapped_unzip_and_upload_treated_response(
    dataset_id: str,
    process_load_id: str,
    response_bucket: str,
    response_zip_key: str,
    destination_bucket: str,
    destination_prefix: str
):
    """
    Event-wrapped call to `s3_streaming_unzip_deid` that streams a treated ZIP from S3,
    uploads its contents back to S3, and returns per-table dataset locations.

    Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        response_bucket (str): S3 bucket containing the treated ZIP.
        response_zip_key (str): Key of the treated ZIP file.
        destination_bucket (str): S3 bucket for extracted objects.
        destination_prefix (str): Prefix where extracted objects are written.

    Returns:
        dict: Mapping of table_name -> "s3://.../<table>_deid.parquet" folder path.

    Raises:
        Exception: If unzip or upload fails.
    """

    # Returns the base s3_read_path (without table folder)
    return s3_streaming_unzip_deid(
        source_bucket=response_bucket,
        source_key=response_zip_key,
        destination_bucket=destination_bucket,
        destination_prefix=destination_prefix
    )

@log_event_decorator("read_deid_parquet_from_s3")
def _wrapped_read_deid_parquet_from_s3(
    dataset_id: str,
    process_load_id: str,
    s3_read_path: str
):
    """
    Event-wrapped reader for a single de-identified Parquet dataset.

    Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        s3_read_path (str): S3 path to the de-identified parquet folder.

    Returns:
        DataFrame: Loaded de-identified data.
    """

    # Returns a DataFrame so the decorator can count()
    return spark.read.parquet(s3_read_path)


@log_event_decorator("process_and_update_target_tables")
def _wrapped_process_and_update_tables(
    dataset_id: str,
    process_load_id: str,
    stage: str,
    src_db_name: dict,
    table_paths: dict,
    max_ts_map: dict
):
    """
    Event-wrapped call to `process_and_update_tables` that loads de-identified data
    into target Delta tables and updates the last_process_datetime map.

    Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        stage (str): Pipeline stage (e.g., "Domain-0-Transformation").
        src_db_name (dict): Map of table_name -> source database name.
        table_paths (dict): Map of table_name -> S3 parquet folder path.
        max_ts_map (dict): Optional map of table_name -> max timestamp from source.

    Returns:
        bool: True on success (propagates exceptions on failure).
    """

    return process_and_update_tables(
        dataset_id=dataset_id,
        process_load_id=process_load_id,
        stage=stage,
        src_db_name=src_db_name,
        table_paths=table_paths,
        max_ts_map=max_ts_map
    )

@log_event_decorator("send_zip_file_to_pet")
def _wrapped_assume_role_and_upload(
    *,
    dataset_id: str,
    process_load_id: str,
    from_path_zip: str,
    bucket_name: str,
    s3_prefix: str,
    role_arn: str,
    session_name: str,
    region: str = "eu-west-2"
):
    """
    Event-wrapped call to `assume_role_and_upload` that uploads a ZIP to S3 using a
    temporary session assumed via the provided role.

    Keyword Args:
        dataset_id (str): PET dataset identifier.
        process_load_id (str): Correlation id for logging.
        from_path_zip (str): Local path to the ZIP file to upload.
        bucket_name (str): Destination S3 bucket name.
        s3_prefix (str): Destination prefix under the bucket.
        role_arn (str): IAM Role ARN to assume.
        session_name (str): STS session name.
        region (str): AWS region, default "eu-west-2".

    Returns:
        Any: Whatever `assume_role_and_upload` returns.
    """


    return assume_role_and_upload(
        from_path_zip=from_path_zip,
        bucket_name=bucket_name,
        s3_prefix=s3_prefix,
        role_arn=role_arn,
        session_name=session_name,
        region=region
    )

@log_event_decorator("verify_row_counts_before_load")
def _wrapped_verify_row_counts_before_load(
    *,
    dataset_id: str,
    process_load_id: str,
    s3_table_paths: dict,        # {table_name: "s3://.../<table>_deid.parquet"}
    pre_pet_row_counts: dict     # {table_name: sent_row_count}
) -> bool:
    """
    Verify that row counts returned from PET match what was sent.
    Expects s3_table_paths to map each table to its de-identified dataset path.
    Raises ValueError with details if any mismatch is found.
    """
    if not isinstance(s3_table_paths, dict):
        msg = f"Expected dict[table->path] for s3_table_paths, got {type(s3_table_paths).__name__}"
        log_error(msg)
        raise TypeError(msg)

    to_check = set(pre_pet_row_counts.keys())
    available = set(s3_table_paths.keys())

    # Any table sent but not returned is a mismatch
    missing = sorted(to_check - available)
    mismatches = [(t, pre_pet_row_counts[t], "MISSING_PATH") for t in missing]

    # Check counts for all available tables that were sent
    for t in sorted(to_check & available):
        path = s3_table_paths[t]
        try:
            # Spark can read folder paths with or without trailing slash
            deid_df = spark.read.parquet(path)
            received_count = deid_df.count()
            sent_count = pre_pet_row_counts[t]
            log_info(f"Row count check for '{t}': sent={sent_count}, received={received_count}")
            if received_count != sent_count:
                mismatches.append((t, sent_count, received_count))
        except Exception as rc_e:
            log_error(f"Failed to read de-identified data for '{t}' at {path}: {rc_e}")
            raise

    if mismatches:
        # Example message: "Row count mismatch detected: dids1 sent=100 received=98, dids2 sent=50 received=MISSING_PATH"
        details = ", ".join([f"{t} sent={s} received={r}" for (t, s, r) in mismatches])
        msg = f"Row count mismatch detected: {details}"
        log_error(msg)
        raise ValueError(msg)

    return True


# --------------------------------
# Process-level (final) log wrapper
# --------------------------------
@log_process_decorator()
def _finalize_process(
    dataset_id: str,
    load_type: str,
    process_load_id: str,
    **kwargs
):
    """
    Process-level summary wrapper that feeds `log_process` via `log_process_decorator`.

    Args:
        dataset_id (str): PET dataset identifier.
        load_type (str): Pipeline stage or load type to record.
        process_load_id (str): Correlation id for logging.
        **kwargs:
            status (str): "success" or "failed".
            error_message (Optional[str]): Error text if any.
            source_database_name (str): Context for the process row (default "N/A").
            target_file_name (str): Context for the process row (default "N/A").
            record_count (Optional[int]): Optional record count.

    Returns:
        dict: A payload consumed by the decorator to write the process log.
    """
    return {
        "status": kwargs.get("status", "success"),
        "error_message": kwargs.get("error_message"),
        "source_database_name": kwargs.get("source_database_name", "N/A"),
        "target_file_name": kwargs.get("target_file_name", "N/A"),
        # IMPORTANT: use the actual parameter, not kwargs
        "load_type": load_type,
        "record_count": kwargs.get("record_count"),
    }

# COMMAND ----------

# DBTITLE 1,helper function to derive next_run_due_time
def build_ctrl_df_enriched(ctrl_df_filtered, current_day_of_month: int):

    
    monthly_expr = "transform(split(dates_of_month, ','), d -> cast(trim(d) as int))"

    # --- Step 2: Derive helper arrays (future_dates, next_day_in_month) ---
    ctrl_df_with_arrays = (
        ctrl_df_filtered
            .withColumn("monthly_dates", F.expr(monthly_expr)) \
            .withColumn("future_dates", F.expr(f"filter(monthly_dates, x -> x > {current_day_of_month})"))
            .withColumn(
                "next_day_in_month",
                F.when(F.size("future_dates") > 0, F.expr("array_min(future_dates)"))
                 .otherwise(F.expr("array_min(monthly_dates)"))
            )
    )

    # --- Step 3: Compute next_run_due_time per schedule (DAILY / WEEKLY / MONTHLY) ---
    ctrl_df_enriched = (
        ctrl_df_with_arrays
            .withColumn(
                "next_run_due_time",
                F.when(F.col("schedule") == "DAILY",  F.date_add(F.current_date(), 1))
                 # WEEKLY: per your example, simple +7 days (no per-day calc here)
                 .when(F.col("schedule") == "WEEKLY", F.date_add(F.current_date(), 7))
                 # MONTHLY: use next_day_in_month this month, else wrap to next month
                 .when(F.col("schedule") == "MONTHLY",
                     F.expr("""
                         CASE WHEN size(future_dates) > 0 THEN make_date(year(current_date()), month(current_date()), next_day_in_month)
                         ELSE make_date(year(add_months(current_date(), 1)), month(add_months(current_date(), 1)), next_day_in_month) END
                     """)
                 )
            )
    )
    return ctrl_df_enriched
