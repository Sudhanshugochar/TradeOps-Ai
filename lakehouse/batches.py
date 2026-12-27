"""Manifest-driven incremental processing: which Bronze batches have we not processed yet?"""
import json
import os

import boto3
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from lakehouse.paths import silver_path

CONTROL_PATH = "_control/processed_batches"

MANIFEST_SCHEMA = StructType(
    [StructField(n, StringType()) for n in (
        "batch_id", "dataset", "source", "source_ref",
        "ingestion_timestamp", "processing_status", "data_key")]
    + [StructField("record_count", LongType())]
)


def _s3_client():
    session = boto3.Session(profile_name=os.getenv("AWS_PROFILE") or None,
                            region_name=os.getenv("AWS_REGION", "ap-south-1"))
    return session.client("s3")


def load_manifests(dataset: str) -> list:
    """Read every _manifest.json of a dataset straight from the Bronze bucket.

    Why not spark.read.json? Spark (like Hadoop) silently skips files whose names start
    with '_' or '.', so it can never see _manifest.json. The files are tiny, so boto3 is fine.
    """
    s3 = _s3_client()
    bucket = os.environ["S3_BRONZE_BUCKET"]
    manifests = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{dataset}/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/_manifest.json"):
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
                manifests.append(json.loads(body))
    return manifests


def list_new_batches(spark: SparkSession, dataset: str, reprocess: bool = False):
    """Return a DataFrame of unprocessed, usable manifests (or None if there are none)."""
    from delta.tables import DeltaTable

    usable = [m for m in load_manifests(dataset)
              if m.get("processing_status") in ("success", "partial")]
    if not usable:
        return None
    rows = [{f: m.get(f) for f in MANIFEST_SCHEMA.fieldNames()} for m in usable]
    manifests = spark.createDataFrame(rows, schema=MANIFEST_SCHEMA)

    ctl = silver_path(CONTROL_PATH)
    if not reprocess and DeltaTable.isDeltaTable(spark, ctl):
        done = (spark.read.format("delta").load(ctl)
                .filter(F.col("dataset") == dataset).select("batch_id"))
        manifests = manifests.join(done, "batch_id", "left_anti")
    return manifests


def mark_processed(spark: SparkSession, dataset: str, checked: DataFrame, manifests: DataFrame) -> None:
    """Record per-batch results so the next run skips these batches."""
    from lakehouse.delta_utils import append_delta

    stats = (checked.groupBy("batch_id")
             .agg(F.count("*").alias("rows_in"),
                  F.sum(F.when(F.col("reject_reason").isNull(), 1).otherwise(0)).alias("rows_valid")))
    out = (manifests.select("batch_id")
           .join(stats, "batch_id", "left")
           .select(F.col("batch_id"),
                   F.lit(dataset).alias("dataset"),
                   F.current_timestamp().alias("processed_at"),
                   F.coalesce("rows_in", F.lit(0)).cast("long").alias("rows_in"),
                   F.coalesce("rows_valid", F.lit(0)).cast("long").alias("rows_valid")))
    out = out.withColumn("rows_quarantined", F.col("rows_in") - F.col("rows_valid"))
    append_delta(out, silver_path(CONTROL_PATH))
