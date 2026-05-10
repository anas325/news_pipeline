"""Hourly batch scraping DAG.

Runs each Scrapy spider in the scrapy-runner container via DockerOperator-style
BashOperator. Each spider writes directly to MinIO Bronze + emits to Kafka.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPIDERS = [
    "hespress_fr",
    "hespress_ar",
    "akhbarona",
    "barlamane",
    "bbc",
    "aljazeera",
    "reuters",
]

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="batch_scraping",
    description="Hourly scrape of all configured sources",
    start_date=datetime(2026, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    default_args=default_args,
    tags=["bronze", "ingest"],
) as dag:
    previous = None
    for spider in SPIDERS:
        task = BashOperator(
            task_id=f"scrape_{spider}",
            bash_command=(
                "docker exec scrapy-runner "
                f"scrapy crawl {spider} -s LOG_LEVEL=INFO"
            ),
        )
        if previous:
            previous >> task
        previous = task
