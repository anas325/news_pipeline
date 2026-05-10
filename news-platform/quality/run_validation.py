"""Great Expectations validation on the Silver layer.

Runs the `silver_articles` expectation suite over silver Parquet read with
PySpark. On any failure, exits non-zero so Airflow marks the DAG run failed.
Generates Data Docs HTML in /opt/quality/great_expectations/uncommitted/data_docs.
"""
import os
import sys
import uuid

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest

sys.path.insert(0, "/opt/spark-jobs")
from utils import get_spark, log_pipeline_run  # noqa: E402

SILVER_BUCKET = os.environ["MINIO_SILVER_BUCKET"]
GE_ROOT = "/opt/quality/great_expectations"


SUITE_NAME = "silver_articles"


def build_context():
    """Create or reuse a file-based GE data context."""
    if not os.path.isdir(os.path.join(GE_ROOT, "expectations")):
        os.makedirs(GE_ROOT, exist_ok=True)
        return gx.get_context(project_root_dir=GE_ROOT)
    return gx.get_context(context_root_dir=GE_ROOT)


def ensure_suite(context):
    try:
        context.get_expectation_suite(SUITE_NAME)
    except Exception:
        context.add_expectation_suite(SUITE_NAME)


def add_expectations(validator):
    # Completeness
    for col in ("title", "url", "content", "source"):
        validator.expect_column_values_to_not_be_null(col)
    # Validity — content length
    validator.expect_column_value_lengths_to_be_between("content", min_value=100)
    # Validity — URL format
    validator.expect_column_values_to_match_regex("url", r"^https?://[^\s]+$")
    # Consistency — language in known set
    validator.expect_column_values_to_be_in_set(
        "language", ["fr", "ar", "en", "es"]
    )
    # Uniqueness — url
    validator.expect_column_values_to_be_unique("url")
    validator.save_expectation_suite(discard_failed_expectations=False)


def main():
    run_id = uuid.uuid4().hex
    spark = get_spark("data_quality", run_id)
    df = spark.read.parquet(f"s3a://{SILVER_BUCKET}/articles/")
    n = df.count()
    print(f"[GE] {n} silver rows")
    if n == 0:
        log_pipeline_run("data_quality", run_id, "empty", 0, 0)
        spark.stop()
        return

    context = build_context()
    # Register Spark datasource on the fly
    if "silver_spark" not in [d.name for d in context.list_datasources() if hasattr(d, "name")]:
        try:
            context.sources.add_or_update_spark(name="silver_spark")
        except Exception:
            pass

    ensure_suite(context)
    batch_request = RuntimeBatchRequest(
        datasource_name="silver_spark",
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="silver_articles",
        batch_identifiers={"run_id": run_id},
        runtime_parameters={"batch_data": df},
    )
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=SUITE_NAME,
    )
    add_expectations(validator)

    result = context.run_checkpoint(
        checkpoint_name=None,
        validations=[
            {
                "batch_request": batch_request,
                "expectation_suite_name": SUITE_NAME,
            }
        ],
    ) if False else validator.validate()

    success = bool(result["success"])
    failed = sum(1 for r in result["results"] if not r["success"])
    print(f"[GE] success={success} failed_expectations={failed}")
    context.build_data_docs()

    log_pipeline_run(
        "data_quality", run_id,
        "success" if success else "failed",
        n, n,
        f"failed_expectations={failed}",
    )
    spark.stop()
    if not success:
        sys.exit(2)


if __name__ == "__main__":
    main()
