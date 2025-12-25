# Databricks notebook source
import zipfile
import boto3
from boto3.s3.transfer import TransferConfig
from typing import Union, List, Tuple, Callable, Iterable, Dict, Generator, Any, Optional

# COMMAND ----------

def log_details(prefix: str, message: str):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{prefix}] {message}")

def log_info(message: str):
    log_details(prefix="INFO", message=message)

def log_error(message: str):
    log_details(prefix="ERROR", message=message)

def log_warning(message: str):
    log_details(prefix="WARN", message=message)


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

        
from datetime import datetime
import time
def generate_file_name(dataset_id: str) -> str:
    date_part = datetime.now().strftime("%Y%m%d")
    epoch_millis = int(time.time() * 1000)
    return f"{dataset_id}_{date_part}_{epoch_millis}"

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
 


