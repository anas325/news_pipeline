"""Silver -> Gold DAG: aggregations + load to Postgres warehouse."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)}

SPARK_SUBMIT = (
    "docker exec -e HOME=/tmp -e USER=spark -e LOGNAME=spark -e HADOOP_USER_NAME=spark spark-master spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.driver.host=spark-master "
    "--conf spark.jars.ivy=/tmp/.ivy2 "
    "/opt/spark-jobs/silver_to_gold.py"
)

with DAG(
    dag_id="silver_to_gold",
    description="Aggregate Silver into Gold (MinIO Parquet + Postgres)",
    start_date=datetime(2026, 1, 1),
    schedule_interval="15 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["gold", "warehouse"],
) as dag:
    BashOperator(
        task_id="run_silver_to_gold",
        bash_command=SPARK_SUBMIT,
    )
