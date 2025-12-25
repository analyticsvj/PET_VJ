# Databricks notebook source
# MAGIC %run ./pet_job_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # Flow
# MAGIC Read Data → Pivot & ZIP → Send to IQVIA → Wait → Download & Unzip → Read De-ID Data → Unpivot → Write to target table
# MAGIC
# MAGIC # Steps
# MAGIC
# MAGIC ## Read Source Data from S3
# MAGIC - Look for entries in the deid_jobs DynamoDB table in the "ready" state
# MAGIC - Read the data from the S3 source path for each job
# MAGIC - Combine all of the data to one dataframe, remove duplicates and remove entries that exist in pseudo.pseudo already
# MAGIC
# MAGIC ## Pivot & ZIP for IQVIA
# MAGIC - The data is pivoted to confirm to NHS-PET input spec (columns JobId, NHSNumber, Person_ID, LocalPatientId)
# MAGIC - This pivoted DataFrame is written to a CSV/Parquet format in a local path (/databricks/driver/)
# MAGIC - The files are then zipped into a structured archive with a specific naming convention
# MAGIC - Assume the IQVIA IAM role and upload the ZIP to their S3 ingress bucket
# MAGIC
# MAGIC ## Wait for IQVIA Response
# MAGIC - The pipeline waits (up to MAX_RETRIES × WAIT_TIME) for the pseudonymised ZIP to appear in S3:
# MAGIC     - `s3://nhsd-dspp-core-<env>-pet/deidentified/{WRITE_PATH}_deid.zip`
# MAGIC - Once available it is downloaded and unzipped locally into /databricks/driver/{WRITE_PATH}_deid/
# MAGIC - The unzipped Parquet files are uploaded back to S3 under deidentified/unzip/
# MAGIC
# MAGIC ## Read & Unpivot Pseudonymised Data
# MAGIC - The de-identified data is read from the S3 unzip/ path into Spark
# MAGIC - A custom unpivot() function is used to flatten the data
# MAGIC - Each record becomes one row with: domain, clear, pseudo, pseudo_type, job_id
# MAGIC - Add a generated UUID `id`, and a `created` timestamp
# MAGIC
# MAGIC ## Write to Target Table
# MAGIC - The resulting unpivoted_df is used to populate the pseudo.pseudo table
# MAGIC - The table is optimised and vacuumed before checking for duplicate clear values for Domain-0
# MAGIC
# MAGIC # Parameters
# MAGIC
# MAGIC | Name                  | Type    | Default | Description                                                       |
# MAGIC |-----------------------|---------|---------|-------------------------------------------------------------------|
# MAGIC | **max_jobs_in_batch** | integer | 100  | Max number of deid_job entries to process in one run of this job  |
# MAGIC | **max_retries**       | integer | 300  | Number of times to poll for the de‑identified ZIP from IQVIA      |
# MAGIC | **wait_time**         | integer | 60   | Seconds to wait between each retry (60 s = 1 minutes)       |
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load the parameters
dbutils.widgets.text("max_jobs_in_batch", "100")
dbutils.widgets.text("max_retries", "300")
dbutils.widgets.text("wait_time", "60")  # time in seconds between checking for files sent by IQVIA

_max_jobs_in_batch_raw = dbutils.widgets.get("max_jobs_in_batch").strip()
if not _max_jobs_in_batch_raw:
    raise ValueError("`max_jobs_in_batch` must not be empty")
try:
    MAX_JOBS_IN_BATCH = int(_max_jobs_in_batch_raw)
except ValueError:
    raise ValueError(f"`max_jobs_in_batch` must be an integer (got '{_max_jobs_in_batch_raw}')")
if MAX_JOBS_IN_BATCH <= 0:
    raise ValueError("`max_jobs_in_batch` must be greater than zero")

_max_retries_raw = dbutils.widgets.get("max_retries").strip()
if not _max_retries_raw:
    raise ValueError("`max_retries` must not be empty")
try:
    MAX_RETRIES = int(_max_retries_raw)
except ValueError:
    raise ValueError(f"`max_retries` must be an integer (got '{_max_retries_raw}')")
if MAX_RETRIES <= 0:
    raise ValueError("`max_retries` must be greater than zero")

_wait_time_raw = dbutils.widgets.get("wait_time").strip()
if not _wait_time_raw:
    raise ValueError("`wait_time` must not be empty")
try:
    WAIT_TIME = int(_wait_time_raw)
except ValueError:
    raise ValueError(f"`wait_time` must be an integer (got '{_wait_time_raw}')")
if WAIT_TIME <= 0:
    raise ValueError("`wait_time` must be greater than zero")

log_info(
    f"MAX_JOBS_IN_BATCH={MAX_JOBS_IN_BATCH}, MAX_RETRIES={MAX_RETRIES}, WAIT_TIME={WAIT_TIME}, Total wait time={WAIT_TIME * MAX_RETRIES / 60 / 60}hours")

# COMMAND ----------

# DBTITLE 1,Initialise python
import os
import time
import json

from pyspark.sql.types import *
from dsp.pipeline.deidentify import Deidentify, handle_outstanding_deid_jobs
from datetime import datetime
from shared.aws import ssm_parameter

run_id = dbutils.entry_point.getDbutils().notebook().getContext().currentRunId().toString()[11:-2]
cluster_id = dbutils.notebook.entry_point.getDbutils().notebook().getContext().clusterId().getOrElse(None)
log_info(f"run_id={run_id}, cluster_id={cluster_id}")

deidentify = Deidentify()

env = os.getenv("env")
BUCKET = f"nhsd-dspp-core-{env}-pet"

DATASET_ID = ssm_parameter("/core/pseudo/pet_dataset_id_multi_domain", decrypt=True)
WRITE_PATH = generate_file_name(DATASET_ID)
log_info(f"WRITE_PATH={WRITE_PATH}")

# COMMAND ----------

# DBTITLE 1,Process Domain-0 Deid jobs and create pseudo batch view
log_info("Started Process Domain-0 Deid jobs and create pseudo batch view")

# Get the list of jobs
processing_jobs = deidentify.create_pseudo_queue(spark, MAX_JOBS_IN_BATCH, run_id=int(run_id))

# Stop execution if no valid processing jobs are found
if not processing_jobs:
    log_info("No valid processing jobs found. Stopping notebook execution.")
    dbutils.notebook.exit("No processing jobs to run.")

# Log the content of each job with a timestamp
log_info(f" Processing {len(processing_jobs)} jobs:")
for job in processing_jobs:
    log_info(f"  Job: {job.asDict()}")

log_info(f"Finished Process Domain-0 Deid jobs and create pseudo batch view")

# COMMAND ----------

# DBTITLE 1,Pivot and send to IQVIA
collate_new_ids_and_pivot_and_send_to_iqvia(processing_jobs, WRITE_PATH)

# COMMAND ----------

# DBTITLE 1,Wait for file to be received from IQVIA
deid_key = f"deidentified/{WRITE_PATH}_deid.zip"
log_info(f"Waiting for a response from IQVIA ...")
if wait_for_s3_path(
        BUCKET,
        deid_key,
        MAX_RETRIES,
        WAIT_TIME
):
    s3 = boto3.client("s3")
    local_zip = f"/databricks/driver/{WRITE_PATH}_deid.zip"

    # download into driver directory
    s3.download_file(BUCKET, deid_key, local_zip)

    # unzip into driver directory
    with zipfile.ZipFile(local_zip, "r") as zip_ref:
        zip_ref.extractall("/databricks/driver")

    local_dir = f"/databricks/driver/{WRITE_PATH}_deid"
    s3_prefix = f"deidentified/unzip/{WRITE_PATH}_deid"
    log_info("Uploading unpacked Parquet to S3 …")
    upload_directory_s3(local_dir, BUCKET, s3_prefix)
    log_info(f"Unzipped and uploaded to {s3_prefix}")
else:
    raise TimeoutError(
        f"[WARN]: No de‑identified file at {deid_key} after"
        f"{MAX_RETRIES} attempts, waiting {WAIT_TIME}s each"
    )


# COMMAND ----------

# DBTITLE 1,Read in parquet and unpivot
log_info(f"Read response from IQVIA")
df = spark.read.parquet(f"s3a://{BUCKET}/deidentified/unzip/{WRITE_PATH}_deid/Patient_ids_deid.parquet/")
log_info(f"{df.count()} rows before unpivot")
unpivoted_df = unpivot(df)
log_info(f"{unpivoted_df.count()} rows after unpivot")

if env == 'ref':
    unpivoted_df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Fill out with required columns
log_info(f'Filling out with required columns')
df = add_required_columns_to_id_data(unpivoted_df)
final_df = get_required_columns_for_target_table(df)

# COMMAND ----------

# DBTITLE 1,Write the data to the target table
target = "pseudo.pseudo"

try:
    log_info(f"Starting to process and write to {target}...")
    write_new_ids_data_to_target_table(final_df, target, processing_jobs)
    log_info(f"Write to {target} completed successfully.")
except Exception as e:
    log_error(f"Failed writing DataFrame to {target} — {type(e).__name__}: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Handle outstanding deid jobs
log_info("Calling handle_outstanding_deid_jobs")

handle_outstanding_deid_jobs(processing_jobs, deidentify)

log_info("Finished handle_outstanding_deid_jobs")
