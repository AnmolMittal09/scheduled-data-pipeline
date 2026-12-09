from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = Path.home() / "scheduled-data-pipeline"

BATCH_DATE = (
    "{{ data_interval_end.in_timezone('Asia/Kolkata')"
    ".strftime('%Y-%m-%d') }}"
)

HOLD_SECONDS = "{{ dag_run.conf.get('hold_seconds', 0) }}"


with DAG(
    dag_id="scheduled_data_pipeline",
    description="Scheduled PostgreSQL to Parquet pipeline",
    start_date=pendulum.datetime(
        2026, 12, 6, tz="Asia/Kolkata"
    ),
    schedule="0 9 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "anmol",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["postgresql", "pyspark", "etl"],
) as dag:

    extract_task = BashOperator(
        task_id="extract_data",
        bash_command=(
            f'bash "{PROJECT_DIR}/scripts/run_extract.sh" '
            f'"{BATCH_DATE}"'
        ),
        execution_timeout=timedelta(minutes=15),
    )

    transform_task = BashOperator(
        task_id="transform_data",
        bash_command=(
            f'bash "{PROJECT_DIR}/scripts/run_transform.sh" '
            f'"{BATCH_DATE}" '
            f'"{HOLD_SECONDS}"'
        ),
        execution_timeout=timedelta(minutes=15),
    )

    extract_task >> transform_task