"""Bronze (raw JSON) -> Silver (cleaned Parquet).

Steps:
  1. Read all JSON files in the Bronze bucket.
  2. Strip HTML tags, normalize whitespace + unicode (NFKC).
  3. Detect language via langdetect (fallback to value already in record).
  4. Parse publication_date (FR/AR/EN tolerant via dateutil).
  5. Deduplicate by url hash.
  6. Add processed_at + pipeline_run_id columns.
  7. Write partitioned Parquet to Silver bucket.
"""
import hashlib
import os
import re
import sys
import unicodedata
import uuid

from bs4 import BeautifulSoup
from dateutil import parser as dateparser
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, os.path.dirname(__file__))
from utils import get_spark, log_pipeline_run, now_iso  # noqa: E402

BRONZE_BUCKET = os.environ["MINIO_BRONZE_BUCKET"]
SILVER_BUCKET = os.environ["MINIO_SILVER_BUCKET"]


# --- UDFs --------------------------------------------------------------

def _strip_html(text):
    if not text:
        return ""
    try:
        soup = BeautifulSoup(text, "lxml")
        return re.sub(r"\s+", " ", soup.get_text(separator=" ")).strip()
    except Exception:  # noqa: BLE001
        return text


def _nfkc(text):
    if not text:
        return ""
    return unicodedata.normalize("NFKC", text).strip()


def _detect_lang(text, fallback):
    if not text or len(text) < 20:
        return fallback or "und"
    try:
        from langdetect import detect, DetectorFactory
        DetectorFactory.seed = 0
        return detect(text)
    except Exception:  # noqa: BLE001
        return fallback or "und"


def _parse_date(raw):
    if not raw:
        return None
    try:
        return dateparser.parse(raw).isoformat()
    except Exception:  # noqa: BLE001
        return None


def _url_hash(url):
    if not url:
        return ""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def main():
    run_id = os.environ.get("PIPELINE_RUN_ID") or uuid.uuid4().hex
    spark = get_spark("bronze_to_silver", run_id)

    strip_html = F.udf(_strip_html, StringType())
    nfkc = F.udf(_nfkc, StringType())
    detect_lang = F.udf(_detect_lang, StringType())
    parse_date = F.udf(_parse_date, StringType())
    url_hash = F.udf(_url_hash, StringType())

    bronze_path = f"s3a://{BRONZE_BUCKET}/"
    print(f"[bronze->silver] reading {bronze_path}")

    df = (
        spark.read.option("recursiveFileLookup", "true")
        .json(bronze_path)
    )
    records_in = df.count()
    if records_in == 0:
        print("[bronze->silver] no records found, exiting")
        log_pipeline_run("bronze_to_silver", run_id, "empty", 0, 0)
        spark.stop()
        return

    cleaned = (
        df.withColumn("title", nfkc(F.col("title")))
        .withColumn("content_clean", nfkc(strip_html(F.col("content"))))
        .withColumn("language_det", detect_lang(F.col("content_clean"), F.col("language")))
        .withColumn("publication_ts", F.to_timestamp(parse_date(F.col("publication_date"))))
        .withColumn("url_hash", url_hash(F.col("url")))
        .withColumn("processed_at", F.lit(now_iso()))
        .withColumn("pipeline_run_id", F.lit(run_id))
    )

    # Deduplicate by url_hash (keep first occurrence per url)
    deduped = cleaned.dropDuplicates(["url_hash"])

    silver = deduped.select(
        F.col("url_hash"),
        F.col("title"),
        F.col("author"),
        F.col("publication_ts").alias("publication_date"),
        F.col("category"),
        F.col("content_clean").alias("content"),
        F.col("source"),
        F.col("url"),
        F.col("language_det").alias("language"),
        F.col("scraped_at"),
        F.col("processed_at"),
        F.col("pipeline_run_id"),
        F.coalesce(F.to_date(F.col("publication_ts")), F.current_date()).alias("dt"),
    )
    records_out = silver.count()

    out = f"s3a://{SILVER_BUCKET}/articles/"
    print(f"[bronze->silver] writing {records_out} rows to {out}")
    (
        silver.write.mode("overwrite")
        .partitionBy("source", "dt")
        .parquet(out)
    )
    log_pipeline_run(
        "bronze_to_silver", run_id, "success",
        records_in, records_out, f"out={out}",
    )
    spark.stop()


if __name__ == "__main__":
    main()
