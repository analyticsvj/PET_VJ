# Databricks notebook source
from datetime import datetime, timedelta
from uuid import uuid4
from shared.pet.pet_target_utils import ConfigSource
from shared.pet.pet_target_utils import log_process, log_event
from concurrent.futures import ThreadPoolExecutor

event_process_load_id = str(uuid4())
event_start_datetime = datetime.now()
config_table = "pet.ctrl_dataset_config"
# run one child in a background thread
def _run_child(ds: str):
    try:
        out = dbutils.notebook.run("./pet_domain0_transformations", 0, {"dataset_id": ds,"reset_next_run_due_time": True})        
        return ds, "OK", out
    except Exception as e:
        return ds, "ERR", str(e)

# Instantiate with table name
cfg = ConfigSource(spark,"pet.ctrl_dataset_config", stage="Domain-0-Transformation")
record_count_local = cfg.df.count()
# Exit the notebook after creating a log entry
if record_count_local == 0:
    log_process(
        dataset_id='N/A',
        source_database_name='N/A',
        target_file_name='N/A',
        status="success",
        load_type='N/A',
        start_timestamp=event_start_datetime,
        end_timestamp=datetime.now(),
        last_process_timestamp=event_start_datetime,
        job_run_duration=str(datetime.now() - event_start_datetime),
        error_message=f"No datasets are enabled for PET transformations in pet.ctrl_dataset_config table.",
        record_count=record_count_local,
        process_load_id=event_process_load_id
    )
    dbutils.notebook.exit(f"No datasets are enabled for PET transformations in pet.ctrl_dataset_config table.")

# Get the list of dataset_ids due to run now
scheduled_dataset_ids = cfg.get_scheduled_dataset_ids()   

# Calculate each dataset's new next_run_due_time
next_run_date = cfg.calculate_next_run_date(scheduled_dataset_ids)

# Insert into process log table
log_process(spark,
    dataset_id=scheduled_dataset_ids,
    source_database_name='N/A',
    target_file_name='N/A',
    status="success",
    load_type='N/A',
    start_timestamp=event_start_datetime,
    end_timestamp=datetime.now(),
    last_process_timestamp=event_start_datetime,
    job_run_duration=str(datetime.now() - event_start_datetime),
    error_message=None,
    record_count=record_count_local,
    process_load_id=event_process_load_id
)

# Get the list of dataset_ids skipped for run now
skipped_dataset_ids = cfg.get_skipped_dataset_ids()

for dataset_id in skipped_dataset_ids:
    event_end_datetime = datetime.now()
    event_duration = str(event_end_datetime - event_start_datetime)
    log_event(spark,
        process_load_id=event_process_load_id,
        dataset_id=dataset_id,
        event_name="pet_domain0_transformations is skipped",
        event_start_datetime=event_start_datetime,
        event_end_datetime=event_end_datetime,
        event_status="skipped",
        event_message="Dataset is enabled but not scheduled for today",
        record_count=0
    )

for dataset_id in scheduled_dataset_ids:
    event_end_datetime = datetime.now()
    event_duration = str(event_end_datetime - event_start_datetime)
    log_event(spark,
        process_load_id=event_process_load_id,
        dataset_id=dataset_id,
        event_name="pet_domain0_transformations is started",
        event_start_datetime=event_start_datetime,
        event_end_datetime=event_end_datetime,
        event_status="success",
        event_message="Dataset is enabled and scheduled for today",
        record_count=0
    )

# Fire children and update logs immediately in the main loop
futures = []
with ThreadPoolExecutor(max_workers=8) as ex:
    for rec in next_run_date:
        ds  = rec["dataset_id"]
        nrd = rec["next_run_due_time"]

        # Check last process status from log table
        last_status_df = spark.sql(f"""
            SELECT status FROM pet.log_dataset_process WHERE dataset_id = '{ds}' ORDER BY start_timestamp DESC LIMIT 1""")

        last_status = last_status_df.collect()[0]["status"] if last_status_df.count() > 0 else None

        if last_status == "running":
            # Log and skip running this dataset
            log_event(spark,
                process_load_id=event_process_load_id,
                dataset_id=ds,
                event_name="Dataset run skipped - already running",
                event_start_datetime=event_start_datetime,
                event_end_datetime=datetime.now(),
                event_status="skipped",
                event_message=f"Dataset {ds} is already running. Skipping this execution.",
                record_count=0
            )
            print(f"Skipping {ds} because it is already running.")
            continue  # move to next dataset in loop

        # Launch child for THIS dataset
        futures.append(ex.submit(_run_child, ds))
        print(f"submitted {ds}")

        current_time_str = datetime.now().strftime("%Y-%m-%d")
        next_run_due_str = (nrd.date() if hasattr(nrd, "date") else nrd).strftime("%Y-%m-%d")

