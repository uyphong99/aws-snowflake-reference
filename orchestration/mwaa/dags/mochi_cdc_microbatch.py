"""MWAA (Airflow 2.7) DAG: mochi_cdc_microbatch — every 20 minutes.

Drives the batch CDC lane: RDS -> DMS -> S3 -> Glue -> Parquet -> Snowpipe.
This is the ONLY batch schedule for CDC. Snowflake Tasks stay strictly event-driven
(`WHEN SYSTEM$STREAM_HAS_DATA`) and never share this cron — see README "single source
of time".
"""

from datetime import datetime, timedelta, timezone

import boto3
import pendulum
from airflow import DAG
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

# Config at module scope. NO boto3/network calls here — the MWAA scheduler re-parses
# DAG files frequently, so keep the import path side-effect-free.
S3_BUCKET = "mochi-prod-raw"
BATCH_PREFIX = "batch/"
GLUE_JOB_NAME = "mochi-prod-dms-csv-to-parquet"
LOOKBACK_MINUTES = 25  # > 20m schedule, so we never miss files written at a boundary

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def new_batch_files_present(**context) -> bool:
    """Return True if the batch/ prefix has objects written since the last run.

    WHY this short-circuit: Glue bills a 10-minute minimum per run. Checking the S3
    prefix first means an empty 20m micro-batch (e.g. overnight quiet hours) costs $0
    instead of spinning up a Glue cluster for nothing.
    """
    s3 = boto3.client("s3")
    since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MINUTES)

    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=BATCH_PREFIX):
        for obj in page.get("Contents", []):
            # boto3 LastModified is tz-aware UTC; compare against the aware cutoff.
            if obj["LastModified"] >= since:
                return True
    return False


with DAG(
    dag_id="mochi_cdc_microbatch",
    description="20m CDC micro-batch: S3 prefix check -> Glue -> Snowpipe",
    schedule="*/20 * * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    # WHY max_active_runs=1: the Glue job uses job bookmarks (idempotent), but two
    # overlapping runs would race on the same bookmark state and double-write partitions.
    # Serializing micro-batches keeps Glue's only "state" (the bookmark) coherent.
    max_active_runs=1,
    default_args=default_args,
    tags=["cdc", "batch", "mochi"],
) as dag:

    check_new_data = ShortCircuitOperator(
        task_id="check_new_batch_data",
        python_callable=new_batch_files_present,
    )

    run_glue = GlueJobOperator(
        task_id="run_dms_csv_to_parquet",
        job_name=GLUE_JOB_NAME,
        # Job runtime args are already set in the Glue job's default_arguments; the job
        # is bookmark-idempotent so re-running is safe. wait_for_completion blocks until
        # the DPU cluster finishes and releases, so a slow run doesn't overlap the next.
        wait_for_completion=True,
    )

    check_new_data >> run_glue
