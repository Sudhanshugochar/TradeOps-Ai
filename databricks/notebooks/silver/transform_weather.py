"""Silver job: weather (Open-Meteo) -> weather_observations + weather_forecasts Delta tables.

Run:  docker compose -f docker-compose.spark.yml run --rm spark python databricks/notebooks/silver/transform_weather.py
Add --reprocess to rebuild from all Bronze batches.
"""
import sys

from lakehouse.batches import mark_processed
from lakehouse.pipeline import process, read_raw, start
from lakehouse.spark_session import get_spark
from lakehouse.transforms.weather import (FC_COLUMNS, OBS_COLUMNS, transform_forecasts,
                                          transform_observations, validate_forecasts,
                                          validate_observations)

DATASET = "weather"


def main() -> None:
    spark = get_spark("silver_weather")
    manifests = start(spark, DATASET, "--reprocess" in sys.argv)
    if manifests is None:
        return
    raw = read_raw(spark, manifests).cache()

    obs = process(spark, "weather_observations",
                  validate_observations(transform_observations(raw)),
                  "weather_observations", ["port_id", "observation_timestamp"], OBS_COLUMNS)
    fc = process(spark, "weather_forecasts",
                 validate_forecasts(transform_forecasts(raw)),
                 "weather_forecasts", ["port_id", "forecast_issue_time", "forecast_valid_time"], FC_COLUMNS)

    checked = obs.select("batch_id", "reject_reason").unionByName(fc.select("batch_id", "reject_reason"))
    mark_processed(spark, DATASET, checked, manifests)


if __name__ == "__main__":
    main()
