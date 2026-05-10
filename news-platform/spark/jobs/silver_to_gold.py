"""Silver (clean articles) -> Gold (aggregations) + Postgres warehouse load.

Produces 5 analytical tables:
    articles_by_day, articles_by_category, articles_by_language,
    top_keywords_daily, articles_by_country
Writes Parquet to MinIO Gold AND loads into Postgres warehouse.
"""
import os
import re
import sys
import uuid
from collections import Counter

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

sys.path.insert(0, os.path.dirname(__file__))
from utils import get_spark, log_pipeline_run, SOURCE_COUNTRY  # noqa: E402

SILVER_BUCKET = os.environ["MINIO_SILVER_BUCKET"]
GOLD_BUCKET = os.environ["MINIO_GOLD_BUCKET"]

PG_HOST = os.environ["POSTGRES_HOST"]
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ["POSTGRES_DB"]
PG_USER = os.environ["POSTGRES_USER"]
PG_PASS = os.environ["POSTGRES_PASSWORD"]
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}


# Multilingual stop-word list (small, project-internal).
STOPWORDS = set(
    """a an the and or of for in on with at by from to as is are was were be been being
    this that these those it its they them their our we you he she his her i me my mine
    le la les un une des de du au aux et ou pour sur dans avec par à en est sont être
    cette ces ce que qui quoi comme plus moins très tout tous toute toutes pas non oui
    من في على إلى عن مع هذا هذه ذلك التي الذي و أو ثم لا لم لن قد كان كانت بين بعد قبل
    """.split()
)


def _tokenize(text):
    if not text:
        return []
    text = text.lower()
    tokens = re.findall(r"[\w؀-ۿ]{3,}", text, flags=re.UNICODE)
    return [t for t in tokens if t not in STOPWORDS]


def _top_keywords(text, n=10):
    counts = Counter(_tokenize(text))
    return [w for w, _ in counts.most_common(n)]


def write_pg(df, table, mode="overwrite"):
    (
        df.write.mode(mode)
        .option("truncate", "true")
        .jdbc(JDBC_URL, table, properties=JDBC_PROPS)
    )


def main():
    run_id = os.environ.get("PIPELINE_RUN_ID") or uuid.uuid4().hex
    spark = get_spark("silver_to_gold", run_id)

    silver = spark.read.parquet(f"s3a://{SILVER_BUCKET}/articles/")
    records_in = silver.count()
    if records_in == 0:
        print("[silver->gold] no silver rows, exiting")
        log_pipeline_run("silver_to_gold", run_id, "empty", 0, 0)
        spark.stop()
        return

    # ---- articles_by_day ----
    by_day = (
        silver.groupBy("dt", "source")
        .agg(F.count("*").alias("count"))
        .withColumnRenamed("dt", "date")
        .withColumn("pipeline_run_id", F.lit(run_id))
    )
    by_day.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/articles_by_day/")
    write_pg(by_day, "articles_by_day")

    # ---- articles_by_category ----
    by_cat = (
        silver.groupBy("category", "source")
        .agg(F.count("*").alias("count"))
        .withColumn("pipeline_run_id", F.lit(run_id))
    )
    by_cat.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/articles_by_category/")
    write_pg(by_cat, "articles_by_category")

    # ---- articles_by_language ----
    by_lang = (
        silver.groupBy("language")
        .agg(F.count("*").alias("count"))
        .withColumn("pipeline_run_id", F.lit(run_id))
    )
    by_lang.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/articles_by_language/")
    write_pg(by_lang, "articles_by_language")

    # ---- articles_by_country (derived) ----
    map_expr = F.create_map(*[x for kv in SOURCE_COUNTRY.items()
                              for x in (F.lit(kv[0]), F.lit(kv[1]))])
    by_country = (
        silver.withColumn("country",
                          F.coalesce(map_expr[F.col("source")], F.lit("UNK")))
        .groupBy("country")
        .agg(F.count("*").alias("count"))
        .withColumn("pipeline_run_id", F.lit(run_id))
    )
    by_country.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/articles_by_country/")
    write_pg(by_country, "articles_by_country")

    # ---- top_keywords_daily ----
    top_kw_udf = F.udf(_top_keywords, ArrayType(StringType()))
    kw = (
        silver.withColumn("keywords", top_kw_udf(F.col("content")))
        .select("dt", F.explode("keywords").alias("keyword"))
        .groupBy("dt", "keyword")
        .agg(F.count("*").alias("frequency"))
        .withColumnRenamed("dt", "date")
        .withColumn("pipeline_run_id", F.lit(run_id))
    )
    # Keep top 50 per day to keep table compact
    from pyspark.sql.window import Window
    w = Window.partitionBy("date").orderBy(F.col("frequency").desc())
    kw_top = (
        kw.withColumn("rk", F.row_number().over(w))
        .filter(F.col("rk") <= 50)
        .drop("rk")
    )
    kw_top.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/top_keywords_daily/")
    write_pg(kw_top, "top_keywords_daily")

    records_out = (
        by_day.count() + by_cat.count() + by_lang.count()
        + by_country.count() + kw_top.count()
    )
    log_pipeline_run("silver_to_gold", run_id, "success", records_in, records_out)
    spark.stop()


if __name__ == "__main__":
    main()
