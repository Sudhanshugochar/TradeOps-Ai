"""Gold job (part 1): commodity_analytics, supplier_performance, shipment_analytics, weather_risk.

Run:  docker compose -f docker-compose.spark.yml run --rm spark python databricks/notebooks/gold/analytics_part1.py
Gold tables are derived, so every run recomputes them in full (safe to re-run). A table that fails
its data quality checks is NOT published.
"""
from lakehouse.paths import silver_path
from lakehouse.publish import publish
from lakehouse.spark_session import get_spark
from lakehouse.transforms import gold as G


def main() -> None:
    spark = get_spark("gold_part1")
    silver = lambda t: spark.read.format("delta").load(silver_path(t))  # noqa: E731

    publish(spark, G.commodity_analytics(silver("commodity_prices")),
            "commodity_analytics", ["series_id", "observation_date"],
            {"price": (0, 1e9), "annualized_volatility": (0, 50)})
    publish(spark, G.supplier_performance(silver("suppliers"), silver("shipments")),
            "supplier_performance", ["supplier_id"], {"supplier_risk": (0, 100)})
    publish(spark, G.shipment_analytics(silver("shipments"), silver("ports")),
            "shipment_analytics", ["origin_port_id", "destination_port_id"], {"late_rate": (0, 1)})
    publish(spark, G.weather_risk(silver("weather_forecasts"), silver("ports")),
            "weather_risk", ["port_id"], {"weather_risk": (0, 100)})


if __name__ == "__main__":
    main()
