"""Publish a Gold table: run quality checks first, refuse to publish if a critical check fails."""
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

from lakehouse.delta_utils import append_delta, overwrite_delta
from lakehouse.paths import gold_path
from lakehouse.transforms.quality import quality_metrics


def publish(spark: SparkSession, df: DataFrame, name: str, keys: list, ranges: dict | None = None) -> dict:
    df = df.cache()
    metrics = quality_metrics(df, keys, ranges)
    record = {"run_ts": datetime.now(timezone.utc), "table_name": name, **metrics}
    append_delta(spark.createDataFrame([record]), gold_path(f"_dq_results/{name}"))
    print(f"[gold.{name}]", {k: v for k, v in metrics.items()})
    if not metrics["passed"]:
        raise RuntimeError(f"Gold table '{name}' failed data quality checks; NOT published: {metrics}")
    overwrite_delta(df, gold_path(name))
    return metrics
