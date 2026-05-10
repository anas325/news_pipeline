"""Bronze -> Silver DAG. Submits the PySpark job to spark-master."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)}

SPARK_SUBMIT = (
    "docker exec -e HOME=/tmp -e USER=spark -e LOGNAME=spark -e HADOOP_USER_NAME=spark spark-master spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.driver.host=spark-master "
    "--conf spark.jars.ivy=/tmp/.ivy2 "
    "/opt/spark-jobs/bronze_to_silver.py"
)

with DAG(
    dag_id="bronze_to_silver",
    description="Clean Bronze JSON -> Silver Parquet",
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 * * * *",  # hourly, 5min after batch_scraping
    catchup=False,
    default_args=default_args,
    tags=["silver", "transform"],
) as dag:
    BashOperator(
        task_id="run_bronze_to_silver",
        bash_command=SPARK_SUBMIT,
    )
