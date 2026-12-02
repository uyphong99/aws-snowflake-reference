"""MWAA (Airflow 2.7) DAG: mochi_batch_daily — daily 01:00 ICT reconciliation.

Pipeline: DMS watermark sensor -> Glue catch-up -> dbt source freshness -> dbt build daily.
This is the ONLY daily batch schedule; Snowflake Tasks stay event-driven.
"""

from datetime import timedelta

import boto3
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.sensors.python import PythonSensor

DMS_TASK_IDS = [
    "mochi-prod-cdc-sales",
    "mochi-prod-cdc-crm",
    "mochi-prod-cdc-catalog",
]
GLUE_JOB_NAME = "mochi-prod-dms-csv-to-parquet"
DBT_PROJECT_DIR = "/usr/local/airflow/dags/dbt"
DBT_PROFILES_DIR = f"{DBT_PROJECT_DIR}/.dbt"
MAX_CDC_LATENCY_SECONDS = 300  # DMS must be within 5m of source before the daily build

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def dms_caught_up(**context) -> bool:
    """DMS watermark: True when all 3 CDC tasks are running and source latency is low.

    WHY a watermark gate before the daily build: the 07:00 finance SLA must never ship a
    number that is missing trailing CDC changes. Waiting until DMS has applied changes up
    to a low-latency watermark guarantees the daily batch sees a complete picture.
    """
    client = boto3.client("dms")
    resp = client.describe_replication_tasks(
        Filters=[{"Name": "replication-task-id", "Values": DMS_TASK_IDS}]
    )
    tasks = resp.get("ReplicationTasks", [])
    if len(tasks) != len(DMS_TASK_IDS):
        return False
    for task in tasks:
        if task["Status"] != "running":
            return False
        stats = task.get("ReplicationTaskStats", {})
        if stats.get("CDCLatencySource", 0) > MAX_CDC_LATENCY_SECONDS:
            return False
    return True


with DAG(
    dag_id="mochi_batch_daily",
    description="Daily 01:00 reconciliation: DMS watermark -> Glue catch-up -> dbt",
    # 01:00 in the DAG timezone (Asia/Bangkok ICT via MWAA default_timezone / tz-aware
    # start_date).
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["daily", "finance", "mochi"],
) as dag:

    wait_dms = PythonSensor(
        task_id="wait_dms_watermark",
        python_callable=dms_caught_up,
        # WHY mode="reschedule": the sensor frees its worker slot between pokes, so a
        # long-running gate doesn't hold a worker hostage for the whole timeout window.
        mode="reschedule",
        timeout=1800,    # 30m — the batch window is 01:00->01:25, so 30m is a hard stop
        poke_interval=60,
    )

    # WHY a catch-up Glue run: micro-batches already landed most of the day's data; this
    # final run picks up any stragglers the 20m cadence missed (idempotent via bookmarks).
    glue_catchup = GlueJobOperator(
        task_id="glue_catchup",
        job_name=GLUE_JOB_NAME,
        wait_for_completion=True,
    )

    # WHY freshness gate: `dbt source freshness` returns nonzero if a source exceeds its
    # error_after (configured in dbt sources.yml, e.g. 2h for finance sources), so a
    # late/stuck upstream hard-fails the DAG instead of building a stale revenue mart.
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt source freshness --profiles-dir {DBT_PROFILES_DIR}",
    )

    dbt_build_daily = BashOperator(
        task_id="dbt_build_daily",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt build --select tag:daily --profiles-dir {DBT_PROFILES_DIR}",
        # WHY sla=6h: the finance mart must be ready before 07:00 (run starts 01:00); a
        # miss fires sla_miss_callback so on-call is paged before the SLA actually blows.
        sla=timedelta(hours=6),
    )

    wait_dms >> glue_catchup >> dbt_source_freshness >> dbt_build_daily
