# Databricks notebook source
from dsp.udfs.pet_target_utils import(_wrapped_validate_dissemination_dataset,_finalize_process,_wrapped_fetch_table_config,_wrapped_fetch_table_names_and_fields,
_wrapped_fetch_source_table_df,_wrapped_write_table_to_parquet,_wrapped_zip_files_to_bucket,_wrapped_wait_for_s3_path,_wrapped_unzip_and_upload_treated_response,
_wrapped_verify_row_counts_before_load,_wrapped_read_deid_parquet_from_s3)
from dsp.udfs.pet_job_utils import log_details, log_info, log_error, log_warning, generate_file_name
from shared.aws import ssm_parameter
from typing import Dict, Set, Any

# COMMAND ----------

def pet_dissemination_transformation(    
    dataset_id: str,
    customer_domain_id: str,
    dict_of_tbl_df: Dict[str, DataFrame],
    max_retries: int = 30,
    wait_time: int = 60
) -> Dict[str, Any]:    
    
    """
    Run the PET dissemination transformation end-to-end for a given dataset.

    Workflow:
        1. Validate dataset configuration and input fields.
        2. Fetch control configuration for the dataset.
        3. Build a mapping of tables and allowed fields from control metadata.
        4. For each input DataFrame:
           - Cast all columns to string.
           - Validate against configured fields.
           - Write non-empty tables to Parquet in the raw S3 bucket.
        5. Zip all written Parquet files and inject parameters.json (with customer domain id).
        6. Upload the zip file to the PET ingress bucket using an assumed IAM role.
        7. Wait for the treated (de-identified) zip to arrive in the egress bucket.
        8. Stream-unzip the treated results into S3.
        9. Verify that row counts match between sent and received data.
       10. Load de-identified Parquet files back into Spark and return them in the output map.
       11. Log process-level success or failure.

    Args:
        dataset_id (str): Unique PET dataset identifier.
        customer_domain_id (str): External customer domain identifier (included in parameters.json).
        dict_of_tbl_df (Dict[str, DataFrame]): Mapping of table_name -> Spark DataFrame
            containing raw data to be sent for PET treatment.
        max_retries (int, optional): Max attempts to poll for treated output in S3. Default 30.
        wait_time (int, optional): Seconds to wait between retries. Default 60.

    Returns:
        Dict[str, Any]: A dictionary with keys:
            - "results": Dict[table_name, DataFrame or None] -> de-identified results or original/skipped.
            - "pet_status": Dict[table_name, str] -> "success", "failed", or "skipped".
            - "description": Dict[table_name, str] -> descriptive message per table.

    Raises:
        ValueError: If validation or configuration retrieval fails.
        TimeoutError: If treated output is not found in S3 within retry limits.
        Exception: For dataset-level or per-table failures during processing.
    """
    env = os.getenv("env")

    # PET_ACCOUNT_ID = ssm_parameter("/core/pet_target/pet_target_account_id", decrypt=True)
    # PET_ENV_NAME = ssm_parameter("/core/pet_target/pet_target_env_name", decrypt=True)
    # PET_BUCKET_NAME = ssm_parameter("/core/pet_target/pet_target_bucket_name", decrypt=True)
    # PET_BUCKET_PREFIX = ssm_parameter("/core/pet_target/pet_target_bucket_prefix", decrypt=True)
    # ROLE_ARN = f'arn:aws:iam::{PET_ACCOUNT_ID}:role/pa-pet-tenant-s3-ingress-dps-target-{PET_ENV_NAME}'
    # SESSION_NAME = 'dpspets3ingress'
    # BUCKET = f"nhsd-dspp-core-{env}-pet-target"    

    BUCKET= f"nhsd-dspp-core-{env}-pet"
    RAW_BUCKET=f"s3://{BUCKET}"
    BUCKET_PATH=f"pet/{dataset_id}"

    stage= "Data-Provisioning"

    event_process_load_id = str(uuid4())

    start_timestamp = datetime.now()

    output:       Dict[str, DataFrame] = {}
    pet_status:   Dict[str, str]       = {}
    description:  Dict[str, str]       = {}
    processed_tables: Set[str]         = set()  # tables successfully written to parquet
    pre_pet_row_counts: Dict[str, int] = {} 

    try:
        # ---------------- VALIDATION ----------------
        valid, validation_error = _wrapped_validate_dissemination_dataset(
            dataset_id=dataset_id, stage=stage, process_load_id=event_process_load_id
        )
        if not valid:
            log_error(f"Validation failed for {dataset_id}: {validation_error}")
            _finalize_process(
                dataset_id=dataset_id,
                load_type="N/A",
                process_load_id=event_process_load_id,
                source_database_name="N/A",
                target_file_name="N/A",
                status="failed",
                error_message=str(validation_error),
                record_count=None
            )
            raise ValueError(validation_error)
        else:
            log_info(f"Validation passed for {dataset_id}")

        # ---------------- FETCH CONFIG ----------------
        config = _wrapped_fetch_table_config(
            dataset_id=dataset_id, stage=stage, process_load_id=event_process_load_id
        )
        if not config or not config.pet_dataset_id:
            msg = f"Empty or invalid configuration for dataset '{dataset_id}' at stage '{stage}'."
            log_error(msg)
            _finalize_process(
                dataset_id=dataset_id,
                load_type=stage,
                process_load_id=event_process_load_id,
                source_database_name="N/A",
                target_file_name="N/A",
                status="failed",
                error_message=msg,
                record_count=None
            )
            raise ValueError(msg)
            
        pet_dataset_id = config.pet_dataset_id
        WRITE_PATH = generate_file_name(pet_dataset_id)
        log_info(f"Fetched config for dataset {dataset_id}")

        # ---------------- BUILD CONFIG MAP ----------------
        input_fields_df = (
            spark.table("pet.ctrl_dataset_input_fields")
                 .filter((F.col("dataset_id") == dataset_id) &
                         (F.col("stage")      == stage))
                 .select("table_name", "field_name")
        )
        config_map: Dict[str, Set[str]] = {}
        for row in input_fields_df.collect():
            config_map.setdefault(row.table_name, set()).add(row.field_name)

        # ---------------- PROCESS EACH TABLE (write parquet only) ----------------
        for tbl_name, df in dict_of_tbl_df.items():
            # cast all columns to string for PET
            df = df.select(*[
                F.col(c).cast("string").alias(c)
                for c in df.columns
            ])

            try:
                allowed      = config_map.get(tbl_name, set())
                intersection = set(df.columns) & allowed

                if tbl_name not in config_map:
                    pet_status[tbl_name] = "skipped"
                    description[tbl_name] = "config not matched"
                    output[tbl_name] = df
                    continue

                if not intersection:
                    pet_status[tbl_name] = "skipped"
                    description[tbl_name] = "No field matched for pet treatment"
                    output[tbl_name] = df
                    continue
                
                df = df.select(*intersection)

                sent_count = df.count()
                pre_pet_row_counts[tbl_name] = sent_count

                _wrapped_write_table_to_parquet(
                    dataset_id=dataset_id, process_load_id=event_process_load_id,
                    selected_df=df, RAW_BUCKET=RAW_BUCKET, BUCKET_PATH=BUCKET_PATH, WRITE_PATH=WRITE_PATH, table=tbl_name
                )
                log_info(f"Table '{tbl_name}' written to {WRITE_PATH}")
                processed_tables.add(tbl_name)

            except Exception as e:               
                # record failure context and keep going to allow other tables.
                pet_status[tbl_name] = "failed"
                description[tbl_name] = f"Error during parquet write: {str(e)}"
                output[tbl_name] = None
                log_error(f"Error writing parquet for '{tbl_name}': {e}")

        # ---------------- ZIP / SEND / WAIT / UNZIP / READ ----------------
        
        # only proceed to PET roundtrip if at least one table was actually written
        if processed_tables:
            try:
                _wrapped_zip_files_to_bucket(
                    dataset_id=dataset_id, process_load_id=event_process_load_id,
                    BUCKET=BUCKET, BUCKET_PATH=BUCKET_PATH, WRITE_PATH=WRITE_PATH,
                    customer_domain_id=customer_domain_id
                )
                log_info("Parquet file and parameter.json written into a zip file")

                if os.path.exists(f"{WRITE_PATH}.zip"):
                    os.remove(f"{WRITE_PATH}.zip")

                # send zip file to PET (commented; keep as-is)
                # FROM_PATH_ZIP = f"{WRITE_PATH}.zip"

                log_info("Sending zip file to pet for treatment/de-identification") 

                # _wrapped_assume_role_and_upload(
                #     dataset_id=dataset_id,
                #     process_load_id=event_process_load_id,
                #     from_path_zip=f"{WRITE_PATH}.zip",
                #     bucket_name=PET_BUCKET_NAME,
                #     s3_prefix=PET_BUCKET_PREFIX,
                #     role_arn=ROLE_ARN,
                #     session_name=SESSION_NAME,
                #     region="eu-west-2"
                # )

                response_zip_key = f"deidentified/{WRITE_PATH}_deid.zip"
                response_bucket = BUCKET

                log_info(f"Waiting for treated ZIP at s3://{response_bucket}/{response_zip_key}")

                file_found = _wrapped_wait_for_s3_path(
                    bucket_name=response_bucket,
                    path_prefix=response_zip_key,
                    max_retries=max_retries,
                    wait_time=wait_time,
                    dataset_id=dataset_id,                
                    process_load_id=event_process_load_id 
                )
                if not file_found:
                    raise TimeoutError(f"Treated file not found: {response_zip_key}")

                # define destination prefix (used by unzip)
                destination_prefix = f"deidentified/unzip/{WRITE_PATH}_deid"                

                s3_read_path = _wrapped_unzip_and_upload_treated_response(
                    dataset_id=dataset_id,
                    process_load_id=event_process_load_id,
                    response_bucket=response_bucket,
                    response_zip_key=response_zip_key,
                    destination_bucket=response_bucket,
                    destination_prefix=destination_prefix
                )
                # s3_read_path is the base prefix containing all <table>_deid.parquet folders
                log_info(f"Unzipped treated zip file to {s3_read_path}")                

                # Compare sent vs received row counts per table; raise on mismatch
                log_info("Verifying row counts between data sent to PET and treated results for each table...")       
                _wrapped_verify_row_counts_before_load(
                    dataset_id=dataset_id,
                    process_load_id=event_process_load_id,
                    s3_table_paths=s3_read_path,
                    pre_pet_row_counts=pre_pet_row_counts
                )

                # Now read each processed table's de-identified folder and set per-table status
                for tbl_name in processed_tables:
                    try:
                        per_table_path = s3_read_path.get(tbl_name)
                        if not per_table_path:
                            pet_status[tbl_name] = "failed"
                            output[tbl_name] = None
                            description[tbl_name] = f"No de-identified path returned for '{tbl_name}'"
                            log_error(description[tbl_name])
                            continue
                       
                        log_info(f"Reading unzipped de-identified parquet data from {s3_read_path} ...")

                        result_df = _wrapped_read_deid_parquet_from_s3(
                            dataset_id=dataset_id, process_load_id=event_process_load_id,
                            s3_read_path=per_table_path
                        )

                        pet_status[tbl_name] = "success"
                        output[tbl_name]      = result_df
                        description[tbl_name] = f"Processed table '{tbl_name}' end-to-end."

                    except Exception as e:
                        pet_status[tbl_name] = "failed"
                        output[tbl_name] = None
                        description[tbl_name] = f"Error reading de-identified output: {str(e)}"
                        log_error(f"Error reading de-identified output for '{tbl_name}': {e}")

            except TimeoutError as e:
                # dataset-level failure for PET roundtrip
                log_error(str(e))
                raise

            except Exception as e:
                # dataset-level failure for PET roundtrip
                log_error(f"Dataset-level error during PET roundtrip: {e}")
                raise
        else:
            # No tables were written -> skip PET roundtrip, mark each table as skipped if not already set
            for tbl_name in dict_of_tbl_df.keys():
                pet_status.setdefault(tbl_name, "skipped")
                description.setdefault(tbl_name, "No rows or config mismatch; skipped prior to PET.")
                output.setdefault(tbl_name, dict_of_tbl_df[tbl_name])

        # ---------------- FINALIZE (single process row) ----------------
        _finalize_process(
            dataset_id=dataset_id,
            source_database_name="N/A",
            target_file_name="N/A",
            status="success",
            load_type=stage,
            error_message=None,
            record_count=None,
            process_load_id=event_process_load_id,
        )

        return {
            "results":    output,
            "pet_status": pet_status,
            "description": description
         
        }

    except Exception as e:
        # Dataset-level finalize on any unhandled error
        _finalize_process(
            dataset_id=dataset_id,
            source_database_name="N/A",
            target_file_name="N/A",
            status="failed",
            load_type=stage,
            error_message=str(e),
            record_count=None,
            process_load_id=event_process_load_id,
        )
        # Re-raise to signal failure to caller/orchestrator
        raise
