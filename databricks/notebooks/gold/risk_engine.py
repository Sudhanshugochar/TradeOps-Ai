"""Gold job (part 2): operational_risk, cargo_exposure, executive_metrics.

Needs the Silver tables and the Gold tables from analytics_part1.py.
Run:  docker compose -f docker-compose.spark.yml run --rm spark python databricks/notebooks/gold/risk_engine.py
"""
from pyspark.sql import functions as F

from lakehouse.paths import gold_path, silver_path
from lakehouse.publish import publish
from lakehouse.spark_session import get_spark
from lakehouse.transforms import risk as R


def main() -> None:
    spark = get_spark("gold_risk_engine")
    silver = lambda t: spark.read.format("delta").load(silver_path(t))  # noqa: E731
    gold = lambda t: spark.read.format("delta").load(gold_path(t))      # noqa: E731

    shipments, ports = silver("shipments"), silver("ports")
    weather, suppliers, commodities = gold("weather_risk"), gold("supplier_performance"), gold("commodity_analytics")

    # The shipment statuses are a snapshot: "as of" is when the newest shipment batch was ingested.
    as_of = shipments.agg(F.max("ingested_at")).first()[0]
    print("as_of:", as_of)

    op = R.operational_risk(shipments, ports, weather, suppliers, commodities, as_of).cache()
    publish(spark, op, "operational_risk", ["shipment_id"], R.RISK_RANGES)

    exposure = R.cargo_exposure(op).cache()
    publish(spark, exposure, "cargo_exposure", ["shipment_id"],
            {"overall_risk_score": (0, 100), "cargo_value": (0, 1e12)})

    publish(spark, R.executive_metrics(exposure, commodities, weather, as_of), "executive_metrics", ["as_of"])


if __name__ == "__main__":
    main()
