"""Shared helpers for Spark jobs (SparkSession factory, S3A config, lineage)."""
import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession


def get_spark(app_name: str, pipeline_run_id: str | None = None) -> SparkSession:
    """Build a SparkSession configured for s3a:// against MinIO."""
    endpoint = os.environ["MINIO_ENDPOINT"]
    access = os.environ["MINIO_ROOT_USER"]
    secret = os.environ["MINIO_ROOT_PASSWORD"]
    run_id = pipeline_run_id or uuid.uuid4().hex

    builder = (
        SparkSession.builder.appName(f"{app_name}::{run_id}")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access)
        .config("spark.hadoop.fs.s3a.secret.key", secret)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.driver.extraJavaOptions", f"-Dpipeline.run.id={run_id}")
    )
    spark = builder.getOrCreate()
    spark.conf.set("pipeline.run.id", run_id)
    return spark


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# Source -> ISO country mapping used by Gold layer.
SOURCE_COUNTRY = {
    "hespress_fr": "MA",
    "hespress_ar": "MA",
    "akhbarona": "MA",
    "barlamane": "MA",
    "bbc": "GB",
    "aljazeera": "QA",
    "reuters": "US",
}


def log_pipeline_run(stage: str, run_id: str, status: str,
                     records_in: int = 0, records_out: int = 0,
                     details: str = "") -> None:
    """Insert a row into the pipeline_runs Postgres table for lineage/auditing."""
    import psycopg2
    try:
        conn = psycopg2.connect(
            host=os.environ["POSTGRES_HOST"],
            port=os.environ.get("POSTGRES_PORT", "5432"),
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            dbname=os.environ["POSTGRES_DB"],
        )
        with conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO pipeline_runs
                   (run_id, stage, status, records_in, records_out, details, ts)
                   VALUES (%s,%s,%s,%s,%s,%s, now())""",
                (run_id, stage, status, records_in, records_out, details),
            )
        conn.close()
    except Exception as exc:  # noqa: BLE001
        # Don't fail the Spark job because audit logging failed
        print(f"[utils] pipeline_runs log failed: {exc}")
