"""Manifest-driven incremental processing: which Bronze batches have we not processed yet?"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from lakehouse.paths import bronze_path, silver_path

CONTROL_PATH = "_control/processed_batches"


def list_new_batches(spark: SparkSession, dataset: str, reprocess: bool = False):
    """Return a DataFrame of unprocessed, usable manifests (or None if Bronze has none yet)."""
    from delta.tables import DeltaTable

    try:
        manifests = spark.read.json(bronze_path(f"{dataset}/*/*/_manifest.json"))
    except AnalysisException:
        return None
    manifests = manifests.filter(F.col("processing_status").isin("success", "partial"))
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
