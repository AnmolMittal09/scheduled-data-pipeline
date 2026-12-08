
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = Path.home() / "scheduled-data-pipeline"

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

    run_pipeline = BashOperator(
        task_id="run_pipeline",
        bash_command=(
            f'bash "{PROJECT_DIR}/scripts/run_pipeline.sh" '
            '"{{ data_interval_end.in_timezone(\'Asia/Kolkata\').strftime(\'%Y-%m-%d\') }}" '
            '"{{ dag_run.conf.get(\'hold_seconds\', 0) }}"'
        ),
        execution_timeout=timedelta(minutes=15),
    )
