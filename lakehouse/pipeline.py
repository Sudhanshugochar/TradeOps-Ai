"""Shared building blocks for Silver jobs (manifests -> raw -> validate -> quarantine -> MERGE)."""
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.batches import list_new_batches, mark_processed
from lakehouse.delta_utils import append_delta, upsert
from lakehouse.io import read_json_batches
from lakehouse.paths import bronze_path, silver_path
from lakehouse.transforms.common import latest_per_key


def start(spark: SparkSession, dataset: str, reprocess: bool = False):
    """Return manifests (batch_id, source, data_key, ingested_at) of unprocessed batches, or None."""
    manifests = list_new_batches(spark, dataset, reprocess)
    if manifests is None or manifests.limit(1).count() == 0:
        print(f"[{dataset}] No new Bronze batches. Nothing to do.")
        return None
    manifests = manifests.select(
        "batch_id", "source", "data_key",
        F.to_timestamp("ingestion_timestamp").alias("ingested_at")).cache()
    print(f"[{dataset}] New Bronze batches: {manifests.count()}")
    return manifests


def read_raw(spark: SparkSession, manifests: DataFrame) -> DataFrame:
    keys = [r.data_key for r in manifests.collect()]
    raw = read_json_batches(spark, [bronze_path(k) for k in keys])
    return raw.join(manifests.select("batch_id", "ingested_at"), "batch_id")


def process(spark: SparkSession, name: str, checked: DataFrame, table: str, keys: list,
            columns: list) -> DataFrame:
    """checked = rows with a reject_reason column (NULL = valid). Quarantines bad rows,
    keeps the latest row per key, MERGEs into Silver, and records data quality metrics."""
    checked = checked.cache()
    valid = checked.filter(F.col("reject_reason").isNull())
    invalid = checked.filter(F.col("reject_reason").isNotNull())
    final = latest_per_key(valid, keys, columns).cache()

    n_in, n_bad, n_final = checked.count(), invalid.count(), final.count()
    n_valid = n_in - n_bad
    if n_bad:
        append_delta(invalid.withColumn("quarantined_at", F.current_timestamp()),
                     bronze_path(f"quarantine/{name}"))
    upsert(spark, final, silver_path(table), keys)

    metrics = {
        "run_ts": datetime.now(timezone.utc), "dataset": name,
        "rows_in": n_in, "rows_valid": n_valid, "rows_invalid": n_bad,
        "rows_after_dedupe": n_final, "duplicates_removed": n_valid - n_final,
        "pass_rate": round(n_valid / n_in, 4) if n_in else 1.0,
    }
    append_delta(spark.createDataFrame([metrics]), silver_path(f"_dq_results/{name}"))
    print(f"[{name}]", {k: v for k, v in metrics.items() if k != "run_ts"})
    if n_bad:
        (invalid.groupBy("reject_reason").count().orderBy(F.desc("count")).show(truncate=False))
    return checked


def run_simple(spark: SparkSession, dataset: str, transform, validate, table: str, keys: list,
               columns: list, reprocess: bool = False, **validate_kwargs) -> None:
    """One Bronze dataset -> one Silver table."""
    manifests = start(spark, dataset, reprocess)
    if manifests is None:
        return
    staged = transform(read_raw(spark, manifests))
    checked = process(spark, dataset, validate(staged, **validate_kwargs), table, keys, columns)
    mark_processed(spark, dataset, checked, manifests)
