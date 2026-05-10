"""Data Quality DAG — runs Great Expectations validation on the Silver layer.

Generates Data Docs HTML under /opt/quality/great_expectations/uncommitted/data_docs.
Failure of any expectation marks the DAG run as failed (so Airflow will alert).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {"owner": "data-eng", "retries": 0, "retry_delay": timedelta(minutes=5)}

GE_CMD = (
    "docker exec spark-master python /opt/quality/run_validation.py"
)

with DAG(
    dag_id="data_quality",
    description="Validate Silver layer with Great Expectations",
    start_date=datetime(2026, 1, 1),
    schedule_interval="10 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["quality", "silver"],
) as dag:
    BashOperator(
        task_id="run_great_expectations",
        bash_command=GE_CMD,
    )
