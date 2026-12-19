import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator

PROJECT_DIR = Path(os.environ.get("RESTAURANT_PROJECT_DIR", Path(__file__).resolve().parents[1])).resolve()
PYTHON = sys.executable

default_args = {
    "owner": "student-team",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=20),
}


def step(task_id, script, extra=""):
    return BashOperator(
        task_id=task_id,
        bash_command=f'cd "{PROJECT_DIR}" && "{PYTHON}" src/{script} {extra}',
        env={"RESTAURANT_PROJECT_DIR": str(PROJECT_DIR)},
        append_env=True,
    )


with DAG(
    dag_id="restaurant_orders_pipeline",
    description="Spark SQL -> Spark ML -> Structured Streaming -> report",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["spark", "big-data", "final-project"],
) as dag:

    check_input = step("check_input", "check_input.py")
    batch = step("batch_processing", "batch_processing.py")
    train = step("train_model", "train_model.py")
    stream = step("streaming_job", "streaming_job.py", "--interval 2 --days-per-file 3")
    report = step("build_report", "build_report.py", "{{ ds }}")

    check_input >> batch >> train >> stream >> report
