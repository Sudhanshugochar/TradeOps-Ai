import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from lakehouse.io import read_json_batches  # noqa: E402
from lakehouse.transforms.weather import (transform_forecasts, transform_observations,  # noqa: E402
                                          validate_forecasts, validate_observations)


def _record(port, wind, marine_ok=True):
    rec = {
        "port_id": port, "latitude": 1.0, "longitude": 2.0,
        "forecast": {
            "current": {"time": "2026-12-22T07:00", "interval": 900, "temperature_2m": 25.1,
                        "wind_speed_10m": 12.3, "precipitation": 0.0},
            "hourly": {"time": ["2026-12-22T00:00", "2026-12-22T01:00"],
                       "temperature_2m": [24.0, 23.5], "precipitation": [0.0, 0.2],
                       "wind_speed_10m": [10.0, wind], "visibility": [24140.0, 20000.0]},
        },
    }
    rec["marine"] = ({"hourly": {"time": ["2026-12-22T00:00", "2026-12-22T01:00"],
                                 "wave_height": [0.8, 1.2]}}
                     if marine_ok else {"error": "HTTPError", "status": 400, "body": "no data"})
    return rec


def _raw(spark, write_batch):
    path = write_batch("weather", "w1", [_record("INDAH", 11.0), _record("QARLF", -3.0, marine_ok=False)])
    return (read_json_batches(spark, [path])
            .withColumn("ingested_at", F.lit("2026-12-22 07:00:00").cast("timestamp")))


def test_observations(spark, write_batch):
    df = validate_observations(transform_observations(_raw(spark, write_batch)))
    rows = {r.port_id: r for r in df.collect()}
    assert rows["INDAH"].wind_speed_kmh == 12.3 and rows["INDAH"].reject_reason is None
    assert rows["INDAH"].observation_timestamp.isoformat() == "2026-12-22T07:00:00"


def test_forecasts_explode_join_waves_and_validate(spark, write_batch):
    df = validate_forecasts(transform_forecasts(_raw(spark, write_batch)))
    assert df.count() == 4  # 2 ports x 2 hours
    indah = {r.forecast_valid_time.hour: r for r in df.filter(F.col("port_id") == "INDAH").collect()}
    assert indah[0].wave_height_m == 0.8 and indah[1].wave_height_m == 1.2
    assert indah[1].precipitation_mm == 0.2 and indah[1].visibility_m == 20000.0
    qarlf = {r.forecast_valid_time.hour: r for r in df.filter(F.col("port_id") == "QARLF").collect()}
    assert qarlf[0].wave_height_m is None            # marine call failed -> no waves, row still kept
    assert qarlf[1].reject_reason == "negative_value"  # wind -3
    assert qarlf[0].reject_reason is None
