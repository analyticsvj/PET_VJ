# Databricks notebook source
# MAGIC %run ./pet_job_utils

# COMMAND ----------

import json
import os
from pyspark.sql import functions as F
import re

# COMMAND ----------

dbutils.widgets.text("input_values", "", "Domain-Dataset Pairs")
input_values_str = dbutils.widgets.get("input_values")
parsed = json.loads(input_values_str) if input_values_str else []

# Convert to tuples
input_values = [tuple(x) for x in parsed]
print("Parsed input_values:", input_values)

# COMMAND ----------

env = os.getenv("env") 
BUCKET = f"nhsd-dspp-core-{env}-pet-target"   
BUCKET_PREFIX = "privitar-nhs-pet-token-bridge-table-for-dars-customers"
RAW_BUCKET = f"{BUCKET}/{BUCKET_PREFIX}"
JOB_NAME = "de-identify-pet-historical-export"
HOST  = f"https://db.{env}.core.data.digital.nhs.uk"

# COMMAND ----------

TOKEN = dbutils.secrets.get("job-token", "jobs_pat")
headers = {"Authorization": f"Bearer {TOKEN}"}

job_id = get_job_id_from_job_name("de-identify-pet-historical-export", HOST, TOKEN)

for dom, ds_id in input_values:
    print(f"\n=== Processing domain: {dom}, dataset_id: {ds_id} ===")
    
    #Trigger the child job (needs domain + dataset_id)
    run_id = run_job_for_domain_dataset(HOST, TOKEN, job_id, dom, ds_id, wait=True)
    print("Triggered child run:", run_id)
    
    #Build src_dom with privitar_pseudo_ID
    src_dom = (spark.table("pseudo.pseudo").filter((F.col("pseudo_type") == "Person_ID") & (F.col("domain") == dom)).select("clear", "domain", F.col("pseudo").alias("privitar_pseudo_ID")))

    #Build src_dom with nhs_pet_pseudo_ID
    new_dom = (spark.table("pseudo.pseudo_pet_historical_export").filter(F.col("domain") == dom).select("clear", "domain", F.col("pseudo").alias("nhs_pet_pseudo_ID")))

    joined = (src_dom.join(new_dom, on=["clear"], how="inner").select("privitar_pseudo_ID", "nhs_pet_pseudo_ID"))

    # (F) Write domain CSV to S3
    dom_key = re.sub(r'[^A-Za-z0-9.,_-]+', '_', str(dom)).strip('_') or "dom"
    file_name = f"{dom_key}_pseudo_keys_bridge_file.csv"    
    write_path = "privitar-nhs-pet-token-bridge-table-for-dars-customers"
    s3_path = write_csv_to_s3(joined, RAW_BUCKET, file_name)
