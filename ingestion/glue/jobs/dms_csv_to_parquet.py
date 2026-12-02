"""Glue 4.0 (PySpark 3.3) job: DMS CSV -> typed Parquet landing.

Pipeline step (batch lane):
  RDS Postgres --DMS full-load-and-cdc (CSV)--> s3://raw/batch/<schema>/<table>/
  --this job--> s3://raw/batch_parquet/<schema>/<table>/dt=<date>/hour=<HH>/

WHY this job is deliberately "thin" (schema/type casting ONLY, no dedup):
  * Glue Job Bookmarks track consumed S3 files per transformation_ctx, giving
    resumable incremental reads with zero external state (no checkpoint DB).
  * We do NOT deduplicate rows here. DMS CDC legitimately emits several versions of
    the same key (U after U, D after I). Dedup is stateful and belongs in Snowflake
    CURATED via QUALIFY ROW_NUMBER(); keeping this job stateless makes it idempotent
    and replay-safe — a failed run can simply be re-triggered.
"""

import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# DMS S3 CSV has NO header: columns are positional, in source-table column order,
# then the DMS metadata columns ("op" I/U/D, then "_ingest_ts"). We therefore keep an
# explicit, versioned schema manifest instead of trusting crawler inference, which
# silently changes types/column-names between runs. Production loads this from the
# versioned S3 manifest (see --manifest_uri in the Glue job default args); the inline
# dict below documents the exact shape for readability.
DEFAULT_MANIFEST = {
    "sales_orders": {
        "source_path": "batch/sales/orders",
        "target_path": "batch_parquet/sales/orders",
        "columns": [
            "order_id", "store_id", "order_ts", "channel", "status",
            "gross_amount", "discount_amount", "net_amount", "currency", "updated_at",
        ],
        "types": {
            "order_id": "long",
            "store_id": "int",
            "order_ts": "timestamp",
            "gross_amount": "decimal(18,2)",
            "discount_amount": "decimal(18,2)",
            "net_amount": "decimal(18,2)",
        },
    },
    "sales_order_items": {
        "source_path": "batch/sales/order_items",
        "target_path": "batch_parquet/sales/order_items",
        "columns": ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "updated_at"],
        "types": {
            "order_item_id": "long",
            "order_id": "long",
            "product_id": "int",
            "quantity": "int",
            "unit_price": "decimal(18,2)",
        },
    },
}

# DMS appends these AFTER the source columns. Order matters: "op" then the configured
# TimestampColumnName. Keep in lockstep with the DMS S3 target settings
# (IncludeOpForFullLoad=true, TimestampColumnName=_ingest_ts).
DMS_META_COLUMNS = ["op", "_ingest_ts"]


def load_manifest(manifest_uri):
    if manifest_uri and manifest_uri != "DEFAULT":
        s3 = boto3.client("s3")
        bucket, key = manifest_uri.replace("s3://", "").split("/", 1)
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    return DEFAULT_MANIFEST


def main():
    args = getResolvedOptions(
        sys.argv, ["JOB_NAME", "manifest_uri", "source_prefix", "target_prefix"]
    )
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    manifest = load_manifest(args.get("manifest_uri", "DEFAULT"))
    source_prefix = args["source_prefix"].rstrip("/")   # e.g. s3://mochi-prod-raw
    target_prefix = args["target_prefix"].rstrip("/")

    for table_key, spec in manifest.items():
        # transformation_ctx names the bookmark: unique per table so a failure on one
        # table doesn't lose the bookmark (and re-read) of another.
        dynf = glueContext.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [f"{source_prefix}/{spec['source_path']}/"], "recurse": True},
            format="csv",
            format_options={"withHeader": False, "separator": ",", "quoteChar": '"'},
            transformation_ctx=f"read_{table_key}",
        )
        df = dynf.toDF()

        # Rename positional CSV columns -> manifest order + DMS metadata columns.
        # toDF() raises if the file's column count differs from the manifest — an
        # intentional guard: schema drift fails loud here instead of mislabeling data.
        df = df.toDF(*(spec["columns"] + DMS_META_COLUMNS))

        # Light, explicit type casting (schema pinning). Bad values cast to NULL;
        # the daily reconciliation DAG checks NULL-violation counts rather than
        # hard-failing the whole landing batch on one dirty row.
        for col, spark_type in spec["types"].items():
            df = df.withColumn(col, F.col(col).cast(spark_type))

        # Normalize the DMS ingest timestamp (ISO-ish string). Pin an explicit format
        # via F.to_timestamp(col, fmt) in the manifest if the source format varies.
        df = df.withColumn("_ingest_ts", F.to_timestamp(F.col("_ingest_ts")))

        # Hive partition columns derive from _ingest_ts (arrival time), so a partition
        # is stable under re-runs — business time partitioning happens in dbt.
        df = (
            df.withColumn("dt", F.date_format(F.col("_ingest_ts"), "yyyy-MM-dd"))
            .withColumn("hour", F.date_format(F.col("_ingest_ts"), "HH"))
        )

        if df.rdd.isEmpty():  # bookmark found no new files -> skip to avoid empty dirs
            continue

        # Append-only, partitioned Parquet. Duplicates are possible on replay; Snowpipe
        # + CURATED dedup downstream absorb them.
        df.write.mode("append").partitionBy("dt", "hour").parquet(
            f"{target_prefix}/{spec['target_path']}/"
        )

    job.commit()


if __name__ == "__main__":
    main()
