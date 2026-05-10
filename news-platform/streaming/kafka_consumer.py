"""Always-on Kafka consumer that lands raw articles into MinIO Bronze.

Topic: raw_articles  (JSON value, one article per message)
Bronze layout: source=<src>/year=YYYY/month=MM/day=DD/<offset>.json
"""
import json
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
)
log = logging.getLogger("kafka-consumer")

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ["KAFKA_TOPIC_RAW"]
ENDPOINT = os.environ["MINIO_ENDPOINT"]
ACCESS = os.environ["MINIO_ROOT_USER"]
SECRET = os.environ["MINIO_ROOT_PASSWORD"]
BUCKET = os.environ["MINIO_BRONZE_BUCKET"]


def make_s3():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def make_consumer():
    last_err = None
    for attempt in range(30):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="bronze-writer",
                enable_auto_commit=True,
                auto_offset_reset="earliest",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
        except NoBrokersAvailable as e:
            last_err = e
            log.warning("Kafka not ready (attempt %s): %s", attempt + 1, e)
            time.sleep(5)
    log.error("Could not connect to Kafka: %s", last_err)
    sys.exit(1)


def main():
    s3 = make_s3()
    consumer = make_consumer()
    log.info("Subscribed to %s", TOPIC)
    for msg in consumer:
        article = msg.value
        now = datetime.now(timezone.utc)
        src = article.get("source", "unknown")
        key = (
            f"streaming/source={src}/"
            f"year={now.year:04d}/month={now.month:02d}/day={now.day:02d}/"
            f"{msg.partition}-{msg.offset}-{uuid.uuid4().hex[:8]}.json"
        )
        try:
            s3.put_object(
                Bucket=BUCKET,
                Key=key,
                Body=json.dumps(article, ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
            )
            log.info("Wrote %s/%s", BUCKET, key)
        except Exception as exc:  # noqa: BLE001
            log.error("Failed write %s: %s", key, exc)


if __name__ == "__main__":
    main()
