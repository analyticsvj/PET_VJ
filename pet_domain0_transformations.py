# Databricks notebook source
from shared.pet.pet_target_utils import(_wrapped_validate_pet_dataset,_finalize_process,_wrapped_fetch_table_config,_wrapped_assume_role_and_upload, _wrapped_fetch_table_names_and_fields,
_wrapped_fetch_source_table_df,_wrapped_write_table_to_parquet,_wrapped_zip_files_to_bucket,_wrapped_wait_for_s3_path,_wrapped_unzip_and_upload_treated_response,
_wrapped_verify_row_counts_before_load,_wrapped_process_and_update_tables,_log_process_running,ConfigSource)
from shared.pet.pet_job_utils import log_details, log_info, log_error, log_warning, generate_file_name
from shared.aws import ssm_parameter
import os
from uuid import uuid4
from datetime import datetime
from datetime import datetime, date, time as dt_time
import time
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

# COMMAND ----------

dbutils.widgets.text("dataset_id", "")
dataset_id = dbutils.widgets.get("dataset_id")
dbutils.widgets.text("timeout_in_mins", "180")
timeout_in_mins = dbutils.widgets.get("timeout_in_mins")
dbutils.widgets.text("reset_next_run_due_time", "false")
reset_next_run_due_time = dbutils.widgets.get("reset_next_run_due_time").strip().lower() in {"1","true","t","yes","y","on"}

try:
    timeout_in_mins = int(timeout_in_mins) if timeout_in_mins else 180
except ValueError:
    timeout_in_mins = 180

# COMMAND ----------

# ================================
# Main Orchestrator
# ================================
def pet_domain0_transformations(spark: SparkSession, *, dataset_id: str, timeout_in_mins: int = 180, reset_next_run_due_time: bool = False):
    """
    Orchestrates the end-to-end domain transformations for a given dataset_id:
      1. Validates the dataset configuration.
      2. Fetches and logs control configuration.
      3. Builds a list of tables & fields to process.
      4. For each table:
         - Reads source data (full or incremental).
         - Skips tables with no data.
         - Writes data to Parquet.
         - Zips and uploads to S3.
         - Waits for, downloads, and unzips treated response.
         - Reads de-identified data.
         - Inserts into the target Delta table.
         - Updates last_process_datetime in control config.
      5. Logs every step as events and a final process summary.
    """
    current_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    event_process_load_id = str(uuid4())
    log_info(f"Process Load Id : {event_process_load_id}")
    stage = "Domain-0-Transformation" 
    process_start_ts = datetime.now()    

    _log_process_running(
    spark=spark,
    dataset_id=dataset_id,
    process_load_id=event_process_load_id,
    load_type="N/A",                 
    source_database_name="N/A",
    target_file_name="N/A",
    start_timestamp=process_start_ts 
    )
    
    env = os.getenv("env")
    PET_ACCOUNT_ID = ssm_parameter("/core/pet_target/pet_target_account_id", decrypt=True)
    PET_ENV_NAME = ssm_parameter("/core/pet_target/pet_target_env_name", decrypt=True)
    PET_BUCKET_NAME = ssm_parameter("/core/pet_target/pet_target_bucket_name", decrypt=True)    
    PET_BUCKET_PREFIX = ssm_parameter("/core/pet_target/pet_target_bucket_prefix", decrypt=True)
    ROLE_ARN = f'arn:aws:iam::{PET_ACCOUNT_ID}:role/pa-pet-tenant-s3-ingress-dps-target-{PET_ENV_NAME}'
    SESSION_NAME = 'dpspets3ingress'
    
    BUCKET = f"nhsd-dspp-core-{env}-pet-target"     
    RAW_BUCKET = f"s3://{BUCKET}"
    BUCKET_PATH = f"pet/{dataset_id}"  
    
    status = "success"
    error_message = None
    tables_str = "N/A"
    table ="N/A"
    record_count = None
    source_database_name = "N/A"
    table_for_log = "N/A"            
    WRITE_PATH = "N/A"     
    
    last_exc = None

    try:

      #hard-fail if dataset_id is missing/blank
      if dataset_id is None or str(dataset_id).strip() == "":          
        msg = "dataset_id is required and cannot be blank or null. Aborting Domain-0 job."
        log_info(msg)
        status = "failed"
        error_message = msg
        raise ValueError(msg)
            
    # --------------------------
    # 1) Validate dataset config
    # --------------------------
      validation_passed, error_message, table_list = _wrapped_validate_pet_dataset(
        spark=spark,
        dataset_id=dataset_id,
        stage=stage,
        process_load_id=event_process_load_id
      )
      if validation_passed:
        table_count = len(table_list) if table_list is not None else 0
        tables_str = ", ".join(table_list) if table_list else "N/A"
        msg = f"Dataset '{dataset_id}' validated successfully. Preparing to process {table_count} tables: {tables_str}."
        log_info(msg)
        
      else:        
        log_error(f"Dataset '{dataset_id}' validation failed. Job will not proceed.")
        tables_str = ", ".join(table_list) if table_list else "N/A"
        status = "failed"
        raise Exception(error_message)

    # --------------------------
    # 2) Fetch control config
    # --------------------------
      config = _wrapped_fetch_table_config(
        spark=spark,
        dataset_id=dataset_id,
        stage=stage,
        process_load_id=event_process_load_id
      )
    
      if not config or not config.pet_dataset_id or not config.load_type:
        msg = f"Empty or invalid configuration for dataset '{dataset_id}' at stage '{stage}'."
        log_error(msg)
        status = "failed"
        error_message = msg
        raise ValueError(msg)

      pet_dataset_id = config.pet_dataset_id
      load_type = config.load_type
      incr_ts_method = config.incremental_timestamp_method
      incr_ts_field = config.incremental_timestamp_field
      incr_header_tbl_link = config.incremental_header_to_tables_link_field
      last_process_ts = config.last_process_datetime
    
      WRITE_PATH = generate_file_name(pet_dataset_id)     
      
    
    # ---------------------------------------
    # 3) Fetch table names & fields to process
    # ---------------------------------------
      table_fields, database_by_table = _wrapped_fetch_table_names_and_fields(
        spark=spark,
        dataset_id=dataset_id,
        stage=stage,
        process_load_id=event_process_load_id
      )

      result_dfs = {}
      if incr_header_tbl_link:
        header_table, link_field_name = incr_header_tbl_link.split('.', 1)
        filtered_table_fields = {t: f for t, f in table_fields.items() if t != header_table}
        filtered_db_by_table  = {t: database_by_table.get(t) for t in filtered_table_fields.keys()}
      else:
        filtered_table_fields = table_fields
        filtered_db_by_table  = database_by_table

    # --------------------------
    # 4) Per-table processing
    # --------------------------
      max_ts_by_table = {}
      pre_pet_row_counts = {}
    
      try:
      
        for table, field_names in filtered_table_fields.items():
          source_database_name = filtered_db_by_table.get(table)
          if not source_database_name:            
            status = "failed"
            error_message = f"No source database_name available for table '{table}'"
            raise ValueError(error_message)
            
          # Read source (full/incremental)
          selected_df, max_ts, err = _wrapped_fetch_source_table_df(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                source_database_name=source_database_name,
                table=table,
                field_names=field_names,
                load_type=load_type,
                incr_ts_field=incr_ts_field,
                last_process_ts=last_process_ts,
                incr_ts_method=incr_ts_method,
                incr_header_tbl_link=incr_header_tbl_link
            )
          
          record_count = 0
          if err:            
            status = "failed"
            error_message = err
            raise Exception(error_message)
            
          if selected_df is None:
            log_info(f"No dataframe returned for table '{table}'. Skipping this table.")
            continue
            
          record_count = selected_df.count()          
          
          if record_count == 0:            
            log_info(f"No records found for table '{table}'. Skipping this table.")
            continue

          log_info(f"Max timestamp received for table '{table}': {max_ts}")

          max_ts_by_table[table] = max_ts
          pre_pet_row_counts[table] = record_count

           # Write parquet to RAW_BUCKET
          _wrapped_write_table_to_parquet(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                selected_df=selected_df,
                RAW_BUCKET=RAW_BUCKET,
                BUCKET_PATH=BUCKET_PATH,
                WRITE_PATH=WRITE_PATH,
                table=table
            )

      except Exception as e:        
        status = "failed"
        error_message = str(e)
        last_exc = e
        raise 

      if not max_ts_by_table:
        msg = f"No records found in any source table for dataset '{dataset_id}'. Stopping before zip/upload."
        log_error(msg)                
        status = "failed"
        error_message = msg
        raise Exception(msg)

      try:
        
        # Zip & upload to S3 ingress
        _wrapped_zip_files_to_bucket(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                BUCKET=BUCKET,
                BUCKET_PATH=BUCKET_PATH,
                WRITE_PATH=WRITE_PATH
            )

        # send zip file to pet for the treatment/de-identification 
        
        log_info("Sending zip file to pet for treatment/de-identification") 

        _wrapped_assume_role_and_upload(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                from_path_zip=f"{WRITE_PATH}.zip",
                bucket_name=PET_BUCKET_NAME,
                s3_prefix=PET_BUCKET_PREFIX,
                role_arn=ROLE_ARN,
                session_name=SESSION_NAME,
                region="eu-west-2"
            )                     

        # 4d) Wait for treated ZIP and unzip via streaming into egress
        response_zip_key = f"egress/{WRITE_PATH}_deid.zip"
        response_bucket = BUCKET

        log_info(f"Waiting for treated ZIP at s3://{response_bucket}/{response_zip_key}")

        file_found = _wrapped_wait_for_s3_path(
                            spark=spark,
                            bucket_name=response_bucket,
                            path_prefix=response_zip_key,
                            max_retries=timeout_in_mins,
                            wait_time=60,
                            dataset_id=dataset_id,                
                            process_load_id=event_process_load_id
            )

        if not file_found:
          status = "failed"
          error_message = f"Treated file not found: {response_zip_key}"
          raise TimeoutError(error_message)

        destination_prefix = f"deidentified/unzip/{WRITE_PATH}_deid"
        
        log_info(f"Unzipping treated zip file to s3://{response_bucket}/deidentified/unzip/{WRITE_PATH}_deid")
        s3_read_path = _wrapped_unzip_and_upload_treated_response(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                response_bucket=response_bucket,
                response_zip_key=response_zip_key,
                destination_bucket=response_bucket,
                destination_prefix=destination_prefix
            )    
        
        log_info("Verifying row counts between data sent to PET and treated results for each table...")

        # Compare sent vs received row counts per table; raise on mismatch        
        _wrapped_verify_row_counts_before_load(
                spark=spark,
                dataset_id=dataset_id,
                process_load_id=event_process_load_id,
                s3_table_paths=s3_read_path,
                pre_pet_row_counts=pre_pet_row_counts
            )
        
        log_info(f"Reading unzipped de-identified parquet data from {s3_read_path} ...")

        # Read de-identified parquet and write it into target database table and update the last_process_datetime in config table
        _wrapped_process_and_update_tables(
                spark=spark,
                dataset_id = dataset_id,
                process_load_id = event_process_load_id,
                stage = stage,
                src_db_name = database_by_table,
                table_paths=s3_read_path,
                max_ts_map=max_ts_by_table,
                load_type=load_type
            )
        
        status = "success"        
        error_message = None

      except Exception as e:        
        status = "failed"
        error_message = str(e)
        last_exc = e
        raise

    except Exception as e_outer:     
      status = "failed"
      if error_message is None:
        error_message = str(e_outer)
      last_exc = e_outer
      
    finally:

      try:
                
        if status =="success" and bool(reset_next_run_due_time):
          cfg = ConfigSource(spark, "pet.ctrl_dataset_config", stage="Domain-0-Transformation")
          log_info(f"Calculating next run date for dataset_id={dataset_id}")
          nrd_list = cfg.calculate_next_run_date([dataset_id]) or []
          
          if not nrd_list:            
                log_info(f"No next run date returned for dataset_id={dataset_id}; skipping next_run_due_time update.")
          else:
                nrd_date = nrd_list[0].get("next_run_due_time")  # expected to be a `date`          
                srdt_df = cfg.df.filter((F.col("stage") == "Domain-0-Transformation") & (F.col("dataset_id") == dataset_id))             
                srdt_row = srdt_df.first()
                if not srdt_row or not srdt_row["schedule_run_due_time"]:
                    run_time_obj = dt_time(0, 0, 0)  # default to midnight if missing
                    log_info(f"No schedule_run_due_time for dataset_id={dataset_id}; defaulting to 00:00:00.")
                else:
                    run_time_str = str(srdt_row["schedule_run_due_time"]).strip()  # 'HH:MM:SS'
                    run_time_obj = datetime.strptime(run_time_str, "%H:%M:%S").time()
                
                next_run_dt = datetime.combine(nrd_date, run_time_obj)                
                
                next_run_ts_str  = next_run_dt.strftime("%Y-%m-%d %H:%M:%S")   # TIMESTAMP for next_run_due_time

                #Update control config
                spark.sql(f"""
                  UPDATE pet.ctrl_dataset_config
                  SET last_run_time     = TIMESTAMP('{current_date_str}'),
                      next_run_due_time = TIMESTAMP('{next_run_ts_str}')
                  WHERE stage = 'Domain-0-Transformation' AND dataset_id = '{dataset_id}'
                """)
                log_info(f"Updated next_run_due_time to {next_run_ts_str} and last_run_time to {current_date_str} for dataset_id={dataset_id}.")

        else:   
          pass    
        
      except Exception as e_nrd:        
        log_error(f"Failed to update next_run_due_time for dataset_id={dataset_id}: {e_nrd}")

      _finalize_process(
            spark=spark,    
            dataset_id=dataset_id,
            load_type=load_type if 'load_type' in locals() else "N/A",
            process_load_id=event_process_load_id,
            source_database_name=source_database_name,           
            target_file_name=(f"{WRITE_PATH}.zip" if WRITE_PATH != "N/A" else WRITE_PATH),
            status=status,
            error_message=error_message,
            record_count=None,
            process_start_timestamp=process_start_ts
        )
      
      if last_exc is not None:        
        raise last_exc
      
      if status == "failed":          
        raise RuntimeError(error_message or "PET Domain-0 Transformations job failed")

# COMMAND ----------

pet_domain0_transformations(
    spark,
    dataset_id =dataset_id,
    timeout_in_mins =timeout_in_mins,
    reset_next_run_due_time=reset_next_run_due_time
    )
