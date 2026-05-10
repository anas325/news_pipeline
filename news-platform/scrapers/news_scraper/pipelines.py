"""Item pipelines: normalize, push to Kafka, persist to MinIO Bronze."""
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from itemadapter import ItemAdapter
from kafka import KafkaProducer

logger = logging.getLogger(__name__)


class NormalizePipeline:
    """Light pre-Kafka normalization: ensure required fields and timestamps."""

    def process_item(self, item, spider):
        adapter = ItemAdapter(item)
        if not adapter.get("scraped_at"):
            adapter["scraped_at"] = datetime.now(timezone.utc).isoformat()
        for f in ("title", "content", "url", "source"):
            if not adapter.get(f):
                spider.logger.warning("Dropping item missing %s: %s", f, dict(adapter))
                from scrapy.exceptions import DropItem
                raise DropItem(f"missing {f}")
        adapter["title"] = (adapter["title"] or "").strip()
        adapter["content"] = (adapter["content"] or "").strip()
        return item


class KafkaPipeline:
    """Send each article as JSON to Kafka raw_articles topic."""

    def __init__(self, bootstrap_servers, topic):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer = None

    @classmethod
    def from_crawler(cls, crawler):
        return cls(
            bootstrap_servers=crawler.settings.get("KAFKA_BOOTSTRAP_SERVERS"),
            topic=crawler.settings.get("KAFKA_TOPIC_RAW"),
        )

    def open_spider(self, spider):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                acks="all",
                retries=3,
            )
        except Exception as exc:  # noqa: BLE001
            spider.logger.error("Kafka producer init failed: %s", exc)
            self.producer = None

    def close_spider(self, spider):
        if self.producer:
            self.producer.flush(10)
            self.producer.close()

    def process_item(self, item, spider):
        if not self.producer:
            return item
        try:
            self.producer.send(self.topic, dict(ItemAdapter(item)))
        except Exception as exc:  # noqa: BLE001
            spider.logger.error("Kafka send failed: %s", exc)
        return item


class BronzeMinioPipeline:
    """Batch-path: write each article as JSON object directly into Bronze.

    Layout: bronze/source=<src>/year=YYYY/month=MM/day=DD/<uuid>.json
    """

    def __init__(self, endpoint, access, secret, bucket):
        self.endpoint = endpoint
        self.access = access
        self.secret = secret
        self.bucket = bucket
        self.s3 = None

    @classmethod
    def from_crawler(cls, crawler):
        s = crawler.settings
        return cls(
            endpoint=s.get("MINIO_ENDPOINT"),
            access=s.get("MINIO_ACCESS_KEY"),
            secret=s.get("MINIO_SECRET_KEY"),
            bucket=s.get("MINIO_BRONZE_BUCKET"),
        )

    def open_spider(self, spider):
        self.s3 = boto3.client(
            "s3",
            endpoint_url=self.endpoint,
            aws_access_key_id=self.access,
            aws_secret_access_key=self.secret,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )

    def process_item(self, item, spider):
        if not self.s3:
            return item
        data = dict(ItemAdapter(item))
        now = datetime.now(timezone.utc)
        key = (
            f"source={data.get('source','unknown')}/"
            f"year={now.year:04d}/month={now.month:02d}/day={now.day:02d}/"
            f"{uuid.uuid4().hex}.json"
        )
        try:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
            )
        except Exception as exc:  # noqa: BLE001
            spider.logger.error("Bronze write failed (%s): %s", key, exc)
        return item
