# Databricks notebook source
# MAGIC %run ./pet_job_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # Flow
# MAGIC Read Data → Pivot & ZIP → Send to IQVIA → Wait → Download & Unzip → Read De-ID Data → Unpivot → Write to target table
# MAGIC
# MAGIC # Steps
# MAGIC
# MAGIC ## Validate Widgets
# MAGIC - A domain_name and dataset_id must be specified for the existing domain
# MAGIC
# MAGIC ## Read Data for Domain-0
# MAGIC - Look for entries in the pseudo.pseudo table for `Domain-0`
# MAGIC
# MAGIC ## Pivot & ZIP for IQVIA
# MAGIC - The data is pivoted to confirm to NHS-PET input spec (columns JobId, NHSNumber, Person_ID, LocalPatientId)
# MAGIC - This pivoted DataFrame is written to a CSV/Parquet format to:
# MAGIC     - `s3://nhsd-dspp-core-<env>-pet/historical/<dataset_id>_<YYYYMMDD>_<NNN>/Patient_ids.parquet`
# MAGIC - The files are then zipped to:
# MAGIC     - `s3://nhsd-dspp-core-<env>-pet/historical/tmp/<dataset_id>_<YYYYMMDD>_<NNN>.zip`
# MAGIC - Assume the IQVIA IAM role and upload the ZIP to their S3 ingress bucket
# MAGIC
# MAGIC ## Wait for IQVIA Response
# MAGIC - The pipeline waits (up to MAX_RETRIES × WAIT_TIME) for the pseudonymised ZIP to appear in S3:
# MAGIC     - `s3://nhsd-dspp-core-<env>-pet/deidentified/<dataset_id>_<YYYYMMDD>_<NNN>_deid.zip`
# MAGIC - Download, unzip on the driver, then upload the extracted Parquet back to:
# MAGIC     - `s3://nhsd-dspp-core-<env>-pet/deidentified/unzip/<dataset_id>_<YYYYMMDD>_<NNN>_deid/`
# MAGIC
# MAGIC ## Read & Unpivot Pseudonymised Data
# MAGIC - The de-identified data is read from the S3 unzip/ path into Spark
# MAGIC - A custom unpivot() function is used to flatten the data
# MAGIC - Each record becomes one row with: domain, clear, pseudo, pseudo_type
# MAGIC - Add a generated UUID `id`, a `created` timestamp, and the `job_id` metadata
# MAGIC
# MAGIC ## Write to Target Table
# MAGIC - The resulting unpivoted_df is inserted into the pseudo.pseudo_pet_historical_export table
# MAGIC
# MAGIC # Parameters
# MAGIC
# MAGIC | Name                  | Type    | Default | Description                                                       |
# MAGIC |-----------------------|---------|---------|-------------------------------------------------------------------|
# MAGIC | **dataset_id**        | string  |''       | Unique identifier used in S3 folder and file naming **Required**  |
# MAGIC | **domain_name**       | string  |''       | New domain suffix for de‑identified data **Required**             |
# MAGIC | **max_retries**       | integer | 30   | Number of times to poll for the de‑identified ZIP from IQVIA      |
# MAGIC | **wait_time**         | integer | 300  | Seconds to wait between each retry (300 s = 5 minutes)      |
# MAGIC

# COMMAND ----------

dbutils.widgets.text('dataset_id', '')
dbutils.widgets.text('domain_name', '') 
dbutils.widgets.text('max_retries', '30')
dbutils.widgets.text('wait_time', '300')

# COMMAND ----------

import os

from shared.aws import ssm_parameter

env = os.getenv("env")
PET_ACCOUNT_ID = ssm_parameter("/core/pseudo/pet_account_id", decrypt=True)
PET_ENV_NAME = ssm_parameter("/core/pseudo/pet_env_name", decrypt=True)
PET_BUCKET_NAME = ssm_parameter("/core/pseudo/pet_bucket_name", decrypt=True)
PET_BUCKET_PREFIX = ssm_parameter("/core/pseudo/pet_bucket_prefix", decrypt=True)

# COMMAND ----------

import zipfile
import boto3

# COMMAND ----------

DATASET_ID = dbutils.widgets.get("dataset_id").strip()
if not DATASET_ID:
    raise ValueError("`dataset_id` must not be empty")

NEW_DOMAIN = dbutils.widgets.get("domain_name").strip()
if not NEW_DOMAIN:
    raise ValueError("`domain_name` must not be empty")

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

log_info(f"DATASET_ID={DATASET_ID}, NEW_DOMAIN={NEW_DOMAIN}, MAX_RETRIES={MAX_RETRIES}, WAIT_TIME={WAIT_TIME}, Total wait time={WAIT_TIME*MAX_RETRIES/60/60}hours")

BUCKET = f"nhsd-dspp-core-{env}-pet"
RAW_BUCKET = f"s3://{BUCKET}"
BUCKET_PATH = "historical"
WRITE_PATH = generate_file_name(DATASET_ID)

## Delete domain pseudos if exists, So that pseudos (token IDs) get refreshed.
spark.sql(f"DELETE FROM pseudo.pseudo_pet_historical_export WHERE domain = '{NEW_DOMAIN}'")

# COMMAND ----------

# DBTITLE 1,Filter pseudo.pseudo to Domain-0 and pivot
log_info(f'Reading from pseudo.pseudo')
df = spark.read.table('pseudo.pseudo')

log_info(f'Reading from pseudo.pseudo_pet_historical_export')
df2 = spark.read.table('pseudo.pseudo_pet_historical_export')

# Get all existing data for domain 0
filtered_df = df.filter(df.domain == 'Domain-0')
filtered_df_count = filtered_df.count()
log_info(f"{filtered_df_count} rows for Domain-0")

# Pivot the data so it is in the correct format for PET
pivoted_df = pivot_domain_data(filtered_df)
pivoted_df_count = pivoted_df.count()
log_info(f"{pivoted_df_count} rows after pivot")

if pivoted_df_count != filtered_df_count:
    raise Exception("Some rows have been lost after pivoting - this needs to be investigated (possibly duplicate ids)")

# COMMAND ----------

# DBTITLE 1,Store pivoted_df to local bucket 
fullpath = os.path.join(RAW_BUCKET, BUCKET_PATH, WRITE_PATH, 'Patient_ids.parquet')
log_info(f'Storing pivoted parquet data to {fullpath} ...')

pivoted_df = pivoted_df.select('NHSNumber', 'Person_ID', 'LocalPatientId' )
pivoted_df.write.mode("overwrite").parquet(fullpath)
log_info(f'Parquet stored in {BUCKET}/{BUCKET_PATH}')

# COMMAND ----------

# DBTITLE 1,Zip data stored to historical and save a copy locally and in S3
zip_to_bucket(BUCKET, BUCKET_PATH, WRITE_PATH)

# COMMAND ----------

# DBTITLE 1,Copy local zip to IQVIA via assume role
FROM_PATH_ZIP = f"{WRITE_PATH}.zip"
ROLE_ARN = f'arn:aws:iam::{PET_ACCOUNT_ID}:role/pa-pet-tenant-s3-ingress-dps-core-{PET_ENV_NAME}'
SESSION_NAME = 'dpspets3ingressdebug'

assume_role_and_upload(
    from_path_zip=FROM_PATH_ZIP,
    bucket_name=PET_BUCKET_NAME,
    s3_prefix=PET_BUCKET_PREFIX,
    role_arn=ROLE_ARN,
    session_name=SESSION_NAME,
    region='eu-west-2'
)

# COMMAND ----------

# DBTITLE 1,Wait to receive data back from IQVIA, Unzip it and store into a df
deid_key = f"deidentified/{WRITE_PATH}_deid.zip"
log_info(f'Waiting for a response from IQVIA ...')
if wait_for_s3_path(
    bucket_name=BUCKET,
    path_prefix=deid_key,
    max_retries=MAX_RETRIES,
    wait_time=WAIT_TIME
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
        f"[ERROR] No de‑identified file at {deid_key} after {MAX_RETRIES} attempts, waiting {WAIT_TIME}s each"
    )


# COMMAND ----------

# DBTITLE 1,Read in parquet and unpivot
log_info(f'Read response from IQVIA')
df = spark.read.parquet(f"s3a://{BUCKET}/deidentified/unzip/{WRITE_PATH}_deid/Patient_ids_deid.parquet/")
log_info(f"{df.count()} rows before unpivot")
unpivoted_df = unpivot(df)
log_info(f"{unpivoted_df.count()} rows after unpivot")

if env == 'ref':
    unpivoted_df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Fill out with required columns
log_info(f'Filling out with required columns')
df = add_required_columns_to_domain_data(unpivoted_df, "HISTORICAL")
final_df = get_required_columns_for_target_table(df)

# COMMAND ----------

# DBTITLE 1,Insert the rows in the target table
target = "pseudo.pseudo_pet_historical_export"

try:
    log_info(f'Writing df to {target}')
    final_df.write.insertInto(target)
    log_info(f'Data written to {target}')
except Exception as e:
    log_error(f'Failed writing DataFrame to {target} — {type(e).__name__}: {e}')
    raise

# COMMAND ----------

# DBTITLE 1,Optimize and Vacuum the target table
from dsp.common.spark_helpers import optimize_table, vacuum_table

optimize_table(spark, table=target)
log_info(f" Optimize {target} completed successfully")

vacuum_table(spark, table=target, retain_hours=24)
log_info(f" Vacuum {target} completed successfully")

# COMMAND ----------

# Ensure that the insert has not created any duplicates
log_info(f" Checking {target} for duplicate clear values in {NEW_DOMAIN}.")
has_clear_duplicates = spark.sql(
    f"SELECT domain, pseudo_type, clear, count(*) FROM {target} WHERE domain = '{NEW_DOMAIN}' GROUP BY domain, pseudo_type, clear HAVING COUNT(*)>1").count()

if has_clear_duplicates:
    raise Exception(f"Duplicate domain, clear and pseudo_type records found in {target} for {NEW_DOMAIN}")

log_info(f" Checking {target} for duplicate pseudo values in {NEW_DOMAIN}.")
has_pseudo_duplicates = spark.sql(
    f"SELECT domain, pseudo_type, pseudo, count(*) FROM {target} WHERE domain = '{NEW_DOMAIN}' AND pseudo IS NOT NULL GROUP BY domain, pseudo_type, pseudo HAVING COUNT(*)>1").count()

if has_pseudo_duplicates:
    raise Exception(f"Duplicate domain, pseudo and pseudo_type records found in {target} for {NEW_DOMAIN}")
