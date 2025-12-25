# Databricks notebook source
# DBTITLE 1,Logging helper functions
from datetime import datetime

def log_details(prefix: str, message: str):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{prefix}] {message}")

def log_info(message: str):
    log_details(prefix="INFO", message=message)

def log_error(message: str):
    log_details(prefix="ERROR", message=message)

def log_warning(message: str):
    log_details(prefix="WARN", message=message)


# COMMAND ----------

# DBTITLE 1,Helper function copied from deidentify.py
from shared.models import DeIdJob, PipelineStatus
from shared.store.base import ModelNotFound
from shared.store.submissions import SubmissionsStore

def resume_deid_submission(deid_job: DeIdJob, submission_store: SubmissionsStore):
    submission_id = None
    try:
        submission = submission_store.get_by_id(submission_id=deid_job.submission_id)
        if submission:
            submission_store.update_status(
                submission.id, PipelineStatus.Pending, PipelineStatus.Suspended, raise_if_condition_fails=False
            )
            submission_id = submission.id
    except ModelNotFound:
        submission_id = None

    return submission_id


# COMMAND ----------

# DBTITLE 1,Generate a unique file name based on the dataset_id and date
def generate_file_name(dataset_id: str) -> str:
    date_part = datetime.now().strftime("%Y%m%d")
    epoch_millis = int(time.time() * 1000)
    return f"{dataset_id}_{date_part}_{epoch_millis}"

# COMMAND ----------

# DBTITLE 1,ZIP files and save a local copy
import zipfile
import boto3

from boto3.s3.transfer import TransferConfig

def zip_to_bucket(
    bucket: str,
    prefix: str,
    write_path: str,
    s3_client=None,
    zip_to_s3: bool = False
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


# COMMAND ----------

# DBTITLE 1,Assume IQVIA Role
import os
import logging
import sys

from botocore.exceptions import ClientError

def assume_role_and_upload(
        from_path_zip: str,
        bucket_name: str,
        s3_prefix: str,
        role_arn: str,
        session_name: str,
        region: str = 'eu-west-2'
) -> None:
    """
    Assume an IAM role and upload a zip file to the specified S3 location,
    using multipart upload for files >5 GB.

    Args:
        from_path_zip (str): Local zip file path.
        bucket_name (str):   S3 bucket name.
        s3_prefix (str):     S3 key prefix.
        role_arn (str):      IAM role ARN to assume.
        session_name (str):  Session name for STS.
        region (str):        AWS region (default 'eu-west-2').
    """
    log_info(f"Assuming role and preparing upload…")
    os.environ['AWS_STS_REGIONAL_ENDPOINTS'] = 'regional'

    # Create an STS client to assume the role.
    sts_client = boto3.client('sts', region_name=region)
    try:
        assumed_role = sts_client.assume_role(
            RoleArn=role_arn,
            RoleSessionName=session_name
        )
    except ClientError:
        logging.error("Error assuming role", exc_info=True)
        sys.exit(1)

    # Extract credentials from the response.
    creds = assumed_role['Credentials']
    access_key = creds['AccessKeyId']
    secret_key = creds['SecretAccessKey']
    session_token = creds['SessionToken']

    # Construct the S3 object key.
    file_name = os.path.basename(from_path_zip)
    s3_key = f"{s3_prefix}/{file_name}"

    s3_client = boto3.client(
        's3',
        region_name=region,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        aws_session_token=session_token
    )

    # Configure multipart upload (5 GB threshold, 100 MB chunks)
    config = TransferConfig(
        multipart_threshold=5 * 1024 * 1024 * 1024,  # 5 GB
        multipart_chunksize=100 * 1024 * 1024,  # 100 MB
        use_threads=True
    )

    # Upload the file.
    try:
        s3_client.upload_file(
            Filename=from_path_zip,
            Bucket=bucket_name,
            Key=s3_key,
            Config=config
        )
        log_info(f"File uploaded successfully to s3://{bucket_name}/{s3_key}")
    except ClientError:
        logging.error("Error occurred during file upload", exc_info=True)
        sys.exit(1)


# COMMAND ----------

# DBTITLE 1,Pivot and Unpivot Functions
from pyspark.sql.functions import min, col, lit
from functools import reduce

def pivot_id_data(df):
    return df.groupBy("correlation_id", "JobId").pivot("pseudo_type").agg(min("clear"))

def pivot_domain_data(df):
    return df.groupBy("id").pivot("pseudo_type").agg(min("clear"))

def unpivot(df):
    columns = df.columns
    suffixes = ["_NHSNumber", "_Person_ID", "_LocalPatientId"]
    unpivoted = []

    has_job_id = "JobId" in df.columns

    for c in columns:
        for suffix in suffixes:
            if c.endswith(suffix):
                domain = c[: -len(suffix)]  # everything before the suffix
                pseudo_type = suffix.strip("_")
                clear_col = pseudo_type if pseudo_type in df.columns else None

                if not clear_col:
                    log_warning(f"Clear column {pseudo_type} not found for pseudo column {c}")
                    continue

                try:
                    selected_cols = [
                        lit(domain).alias("domain"),
                        col(clear_col).alias("clear"),
                        col(f"`{c}`").alias("pseudo"),
                        lit(pseudo_type).alias("pseudo_type")
                    ]
                    if has_job_id:
                        selected_cols.insert(0, col("JobId"))

                    unpivoted.append(
                        df.select(*selected_cols).filter(col(f"`{clear_col}`").isNotNull())
                    )
                except Exception as e:
                    log_error(f"Failed to process column {c}: {e}")
                break

    return reduce(lambda a, b: a.unionByName(b), unpivoted)


# COMMAND ----------

# DBTITLE 1,Send IQVIA Jobs
import shutil
import time

from urllib.parse import urlparse
from shared.aws import ssm_parameter
from typing import List
from pyspark.sql import Row


def collate_new_ids_and_pivot_and_send_to_iqvia(processing_jobs: List[Row], write_path: str):
    from pyspark.sql.functions import col
    from pyspark.sql.types import StringType

    env = os.getenv("env")
    s3 = boto3.client("s3")

    job_info = [(row['job_id'], row['domain'], row['source']) for row in processing_jobs]
    job_ids = list(set([j[0] for j in job_info]))
    source_map = {j[0]: j[2] for j in job_info}

    # Step 1: Combine the IDs from the jobs
    combined_df = None
    for job_id in job_ids:
        s3_input_path = source_map[job_id]
        log_info(f"Reading Parquet files for job_id {job_id} from: {s3_input_path}")
        df = spark.read.format("parquet").load(s3_input_path)
        log_info(f"Records read: {df.count()}")
        if env == 'ref':
            df.show(truncate=False)
        df = df.withColumn("JobId", lit(str(job_id)))
        combined_df = df if combined_df is None else combined_df.unionByName(df)

    if combined_df is None:
        log_info("No pivoted data was collected from any job")
        return

    # Step 2: De-duplicate the IDs
    pre_dedup_count = combined_df.count()
    log_info(f"Combined records before deduplication: {pre_dedup_count}")
    dedup_df = combined_df.dropDuplicates(['clear', 'pseudo_type'])
    post_dedup_count = dedup_df.count()
    log_info(f"Records after deduplication: {post_dedup_count}")
    log_info(f"Removed {pre_dedup_count - post_dedup_count} duplicate rows during initial deduplication")

    # Step 3: Remove rows that already have entries in the target table
    log_info(f"Remaining records before checking pseudo table: {post_dedup_count}")
    df_current_pseudo = (spark.table(f"pseudo.pseudo").where(col("domain") == lit('Domain-0')).alias("target"))
    remaining_df = dedup_df.alias("source").join(
        df_current_pseudo,
        (col("source.pseudo_type") == col("target.pseudo_type"))
        & (col("source.clear") == col("target.clear")),
        "left_anti",
    ).select("correlation_id", "clear", "pseudo_type", "JobId")
    post_remaining_count = remaining_df.count()
    log_info(f"Removed {post_dedup_count - post_remaining_count} rows after checking pseudo table")
    log_info(f"Records after checking pseudo table: {post_remaining_count}")

    # Step 4: Exit if there is nothing to send (create_pseudo_queue should only return jobs that have data to de-identify)
    if post_remaining_count == 0:
        log_info("No remaining data to de-identify")
        return

    # Step 5: Pivot
    pivot_df = pivot_id_data(remaining_df)
    pivot_count = pivot_df.count()
    log_info(f"Records after pivot: {pivot_count}")
    if pivot_count != post_remaining_count:
        raise Exception("Some rows have been lost after pivoting - this needs to be investigated (possibly duplicate correlation_ids)")

    # Drop correlation_id column if exists
    if 'correlation_id' in pivot_df.columns:
        log_info(f"Dropping 'correlation_id' column")
        pivot_df = pivot_df.drop('correlation_id')

    # Ensure required columns
    required_columns = ['JobId', 'NHSNumber', 'Person_ID', 'LocalPatientId']
    for col_name in required_columns:
        if col_name not in pivot_df.columns:
            pivot_df = pivot_df.withColumn(col_name, lit(None))

    final_pivot_df = pivot_df.select(*[col(c).cast(StringType()).alias(c) for c in pivot_df.columns])
    if env == 'ref':
        log_info(f"Final data sent:")
        final_pivot_df.show(truncate=False)
    log_info(f" Final No of records sent: {final_pivot_df.count()}")

    # Step 6: Write to S3
    temppath = os.path.join(f"s3://{BUCKET}", 'pivoted/temp', write_path)
    log_info(f"Writing combined pivot result to temporary S3 path: {temppath}")
    final_pivot_df.coalesce(1).write.mode("overwrite").parquet(temppath)

    # Step 6: Find parquet part file
    parsed = urlparse(temppath)
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)

    part_file = None
    for obj in response.get("Contents", []):
        if obj["Key"].endswith(".parquet"):
            part_file = obj["Key"]
            break

    if not part_file:
        raise Exception("Parquet part file not found in S3")

    log_info(f"Found parquet part file: {part_file}")

    # Step 7: Download locally
    local_tmp_dir = f"/tmp/{write_path}"
    parquet_folder = os.path.join(local_tmp_dir, "Patient_ids.parquet")
    os.makedirs(parquet_folder, exist_ok=True)
    local_parquet_path = os.path.join(parquet_folder, "Patient_ids.snappy.parquet")

    log_info(f"Downloading parquet file locally to: {local_parquet_path}")
    log_info(f"S3 path: s3://{bucket}/{part_file}")
    with open(local_parquet_path, "wb") as f:
        s3.download_fileobj(bucket, part_file, f)

    # Step 8: Zip the file
    zip_path = f"/tmp/{write_path}.zip"
    log_info(f"Creating ZIP archive: {zip_path}")
    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
        zipf.write(parquet_folder, arcname="Patient_ids.parquet/")
        for file in os.listdir(parquet_folder):
            abs_path = os.path.join(parquet_folder, file)
            arcname = os.path.join("Patient_ids.parquet", file)
            zipf.write(abs_path, arcname)

    # Step 9: Upload to IQVIA PET bucket
    env = os.getenv("env")
    PET_ACCOUNT_ID = ssm_parameter("/core/pseudo/pet_account_id", decrypt=True)
    PET_ENV_NAME = ssm_parameter("/core/pseudo/pet_env_name", decrypt=True)
    PET_BUCKET_NAME = ssm_parameter("/core/pseudo/pet_bucket_name", decrypt=True)
    PET_BUCKET_PREFIX = ssm_parameter("/core/pseudo/pet_bucket_prefix", decrypt=True)

    FROM_PATH_ZIP = zip_path
    ROLE_ARN = f'arn:aws:iam::{PET_ACCOUNT_ID}:role/pa-pet-tenant-s3-ingress-dps-core-{PET_ENV_NAME}'
    SESSION_NAME = 'dpspets3ingressdebug'
    
    log_info(
        f"Uploading final ZIP to IQVIA PET bucket: s3://{PET_BUCKET_NAME}/{PET_BUCKET_PREFIX}/{os.path.basename(FROM_PATH_ZIP)}")

    assume_role_and_upload(
        from_path_zip=FROM_PATH_ZIP,
        bucket_name=PET_BUCKET_NAME,
        s3_prefix=PET_BUCKET_PREFIX,
        role_arn=ROLE_ARN,
        session_name=SESSION_NAME,
        region='eu-west-2'
    )

    log_info("Final ZIP archive uploaded successfully to IQVIA PET bucket")

    # Step 10: Cleanup
    # TODO - reinstate this after we're happy with everything
    # log_info(f"Deleting temporary files in s3://{bucket}/{prefix}")
    # s3_resource = boto3.resource("s3")
    # s3_resource.Bucket(bucket).objects.filter(Prefix=prefix).delete()

    log_info(f"Cleaning up local temp folder: {local_tmp_dir}")
    shutil.rmtree(local_tmp_dir, ignore_errors=True)

    log_info("All jobs processed successfully")

    # Step 11: copy the file for debugging
    # TODO - remove this after we're happy with everything
    bucket = f"nhsd-dspp-core-{env}-pet"
    key = f"pivoted/zipped/{os.path.basename(FROM_PATH_ZIP)}"
    log_info(f"Uploading zip file for debug to: s3://{bucket}/{key}")
    # Upload the file
    s3.upload_file(Filename=FROM_PATH_ZIP, Bucket=bucket, Key=key)


# COMMAND ----------

# DBTITLE 1,Wait for IQVIA
def wait_for_s3_path(
        bucket_name: str,
        path_prefix: str,
        max_retries: int,
        wait_time: int,
) -> bool:
    """
    Wait for files to appear under a specific path in an S3 bucket.

    Args:
        bucket_name (str): S3 bucket name.
        path_prefix (str): The S3 prefix to watch.
        max_retries (int): Number of polling attempts.
        wait_time (int):   Seconds to wait between retries.

    Returns:
        bool: True if files appear before exhausting retries, else False.
    """
    s3 = boto3.client("s3")
    retries = 0

    while retries < max_retries:
        resp = s3.list_objects_v2(Bucket=bucket_name, Prefix=path_prefix)
        if resp.get("Contents"):
            log_info(f"Found files under {path_prefix} on attempt {retries + 1}")
            return True

        log_info(f"No files under {path_prefix} (attempt {retries + 1}/{max_retries}); sleeping {wait_time}s…")
        retries += 1
        time.sleep(wait_time)

    log_error(f"No files after {max_retries} retries.")
    return False


# COMMAND ----------

# DBTITLE 1,Upload into S3
def upload_directory_s3(
        local_dir: str, bucket: str, s3_prefix: str
) -> None:
    """
    Recursively upload all files from local_dir to S3 under s3_prefix.
    """
    s3_client = boto3.client("s3")
    for root, _, files in os.walk(local_dir):
        for filename in files:
            local_path = os.path.join(root, filename)
            relative = os.path.relpath(local_path, local_dir)
            s3_key = f"{s3_prefix}/{relative}".replace(os.sep, "/")
            log_info(f"Uploading {local_path} to s3://{bucket}/{s3_key}")
            s3_client.upload_file(local_path, bucket, s3_key)


# COMMAND ----------

# DBTITLE 1,Fill out the required columns for writing to the target table
import uuid

from pyspark.sql.functions import (
    col,
    current_timestamp,
    date_format,
    udf,
)
from pyspark.sql.types import StringType
from pyspark.sql import DataFrame

uuid_udf = udf(lambda: str(uuid.uuid4()), StringType())


def add_required_columns_to_domain_data(input_df: DataFrame, job_id_prefix: str):
    JOB_ID_TIME_STAMP = f"{job_id_prefix}_{datetime.now().strftime('%Y%m%d%H%M')}"

    df = (
        input_df
            .withColumn('id', uuid_udf())
            .withColumn(
                'created',
                date_format(
                    current_timestamp(),
                    "yyyy-MM-dd'T'HH:mm:ss.SSSZ"
                ),
            )
        .withColumn('job_id', lit(JOB_ID_TIME_STAMP))
    )
    return df

def add_required_columns_to_id_data(input_df: DataFrame):
    df = (
        input_df
            .withColumn('id', uuid_udf())
            .withColumn(
                'created',
                date_format(
                    current_timestamp(),
                    "yyyy-MM-dd'T'HH:mm:ss.SSSZ"
            ),
        )
        .withColumnRenamed('JobId', 'job_id')
    )
    return df

def get_required_columns_for_target_table(input_df: DataFrame):
    return input_df.select(
        'id',
        'domain',
        'pseudo_type',
        'pseudo',
        'clear',
        col('created').cast('timestamp').alias('created'),
        'job_id'
    )

# COMMAND ----------

# DBTITLE 1,Write to Target Table
from dsp.common.spark_helpers import optimize_table, vacuum_table
from shared.store.deid_jobs import DeIdJobs

def write_new_ids_data_to_target_table(input_df: DataFrame, target_table: str, processing_jobs: List[Row]) -> None:
    try:
        log_info(f'Writing df to {target_table}')
        input_df.write.mode("append").format("delta").saveAsTable(target_table)
        log_info(f'Data written to {target_table}')

        optimize_table(spark, table=target_table)
        log_info(f" Optimize {target_table} completed successfully")

        vacuum_table(spark, table=target_table, retain_hours=24)
        log_info(f" Vacuum {target_table} completed successfully")

        # Start of copy from merge_pseudo_output
        submission_store = SubmissionsStore()
        # get enabled flag for extract
        for job in processing_jobs:
            if not job.complete_after_retokenisation:
                DeIdJobs.mark_success(job['job_id'])
            # request an extract
            if job.resume_deid_submission and not job.complete_after_retokenisation:
                resume_deid_submission(deid_job=job, submission_store=submission_store)
        # End of copy from merge_pseudo_output
    except Exception as ex:
        log_error(f"Failed inserting into {target_table} — {type(ex).__name__}: {ex}")

        for job in processing_jobs:
            DeIdJobs.mark_failed(job['job_id'])

        raise ex

    # Ensure that the insert has not created any duplicates
    log_info(f" Checking {target_table} for duplicates in Domain-0.")
    has_duplicates = spark.sql(
        f"SELECT domain, pseudo_type, clear, count(*) FROM {target_table} WHERE domain = 'Domain-0' GROUP BY domain, pseudo_type, clear HAVING COUNT(*)>1").count()

    if has_duplicates:
        raise Exception(f"Duplicate domain, clear and pseudo_type records found in {target_table}")

# COMMAND ----------

#Helper to trigger a job from using databricks API 
import requests, time

def run_job_for_domain_dataset(host: str,token: str,job_id: str,domain: str,dataset_id: str,wait: bool = True,poll_sec: int = 5,):

    # 2) Trigger the job
    params = {"domain_name": domain, "dataset_id": dataset_id}
    resp = requests.post(f"{host}/api/2.1/jobs/run-now",headers=headers,json={"job_id": job_id, "notebook_params": params})
    resp.raise_for_status()
    run_id = resp.json()["run_id"]
    print("Triggered run_id:", run_id)
    # 3) Wait for completion
    if wait:
        while True:
            s = requests.get(f"{host}/api/2.1/jobs/runs/get",headers=headers,params={"run_id": run_id}).json()
            life = s["state"]["life_cycle_state"]
            result = s["state"].get("result_state")
            print("Status:", life, result)
            if life in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
                break
            time.sleep(poll_sec)

    return run_id

# COMMAND ----------

#Helper to derive job_id from a job_name
def get_job_id_from_job_name(job_name: str,host: str,token: str, limit=25):
    """Return job_id for a given job_name, handling pagination with offset."""
    target = job_name.strip().lower()
    offset = 0
    while True:
        params = {"limit": limit, "offset": offset}
        resp = requests.get(f"{host}/api/2.1/jobs/list", headers=headers, params=params)
        resp.raise_for_status()
        payload = resp.json()
        for job in payload.get("jobs", []):
            if job["settings"]["name"].strip().lower() == target:
                return job["job_id"]
        if not payload.get("has_more"):
            break
        offset += limit
    raise ValueError(f"Job '{job_name}' not found in workspace {host}")

# COMMAND ----------

#Helper to write csv to s3
def write_csv_to_s3(df, raw_bucket: str, folder_name: str, header: bool = True) -> str:
    """
    Write the given DataFrame to a CSV file in S3 under:
      s3://<raw_bucket>/<file_name>
    Returns the full S3 path.
    """
    fullpath = f"s3a://{raw_bucket}/{folder_name}"

    (df.coalesce(1)   # force single file
       .write
       .mode("overwrite")
       .option("header", header)
       .csv(fullpath))

    logging.info(f"Written CSV dataset to {fullpath}")
    return fullpath
