"""Silver job: commodity prices (EIA daily + FRED monthly) -> cleaned Delta table.

Run inside the Spark container, from the project root:
    docker compose -f docker-compose.spark.yml run --rm spark python databricks/notebooks/silver/transform_commodities.py
Add --reprocess to ignore the processed-batches log and rebuild from all Bronze batches.
"""
import sys
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import functions as F

from lakehouse.batches import list_new_batches, mark_processed
from lakehouse.delta_utils import append_delta, upsert
from lakehouse.io import read_json_batches
from lakehouse.paths import bronze_path, silver_path
from lakehouse.spark_session import get_spark
from lakehouse.transforms.commodities import dedupe_latest, transform_eia, transform_fred, validate

DATASET = "commodity_prices"
SILVER = silver_path("commodity_prices")
QUARANTINE = bronze_path("quarantine/commodity_prices")
DQ_RESULTS = silver_path("_dq_results/commodity_prices")
KEYS = ["series_id", "observation_date"]
TRANSFORMS = {"eia": transform_eia, "fred": transform_fred}


def main() -> None:
    reprocess = "--reprocess" in sys.argv
    spark = get_spark("silver_commodity_prices")

    manifests = list_new_batches(spark, DATASET, reprocess)
    if manifests is None or manifests.limit(1).count() == 0:
        print("No new Bronze batches. Nothing to do.")
        return
    manifests = manifests.select(
        "batch_id", "source", "data_key",
        F.to_timestamp("ingestion_timestamp").alias("ingested_at")).cache()
    print(f"New Bronze batches: {manifests.count()}")

    frames = []
    for source, transform in TRANSFORMS.items():
        keys = [r.data_key for r in manifests.filter(F.col("source") == source).collect()]
        if keys:
            raw = read_json_batches(spark, [bronze_path(k) for k in keys])
            frames.append(transform(raw))
    staged = (reduce(lambda a, b: a.unionByName(b), frames)
              .join(manifests.select("batch_id", "ingested_at"), "batch_id")).cache()

    checked = validate(staged).cache()
    valid = checked.filter(F.col("reject_reason").isNull())
    invalid = checked.filter(F.col("reject_reason").isNotNull())
    deduped = dedupe_latest(valid).cache()

    n_in, n_bad, n_final = checked.count(), invalid.count(), deduped.count()
    n_valid = n_in - n_bad
    if n_bad:
        append_delta(invalid.withColumn("quarantined_at", F.current_timestamp()), QUARANTINE)

    upsert(spark, deduped, SILVER, KEYS)
    mark_processed(spark, DATASET, checked, manifests)

    metrics = {
        "run_ts": datetime.now(timezone.utc), "dataset": DATASET,
        "rows_in": n_in, "rows_valid": n_valid, "rows_invalid": n_bad,
        "rows_after_dedupe": n_final, "duplicates_removed": n_valid - n_final,
        "pass_rate": round(n_valid / n_in, 4) if n_in else 1.0,
    }
    append_delta(spark.createDataFrame([metrics]), DQ_RESULTS)
    print("Silver commodity_prices updated:", {k: v for k, v in metrics.items() if k != "run_ts"})


if __name__ == "__main__":
    main()
