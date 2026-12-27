import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.io import read_json_batches  # noqa: E402
from lakehouse.transforms.commodities import (  # noqa: E402
    SILVER_COLUMNS, dedupe_latest, transform_eia, transform_fred, validate)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def _write(tmp_path, batch_id, payload):
    d = tmp_path / "commodity_prices" / "ingestion_date=2026-12-22" / f"batch_id={batch_id}"
    d.mkdir(parents=True)
    f = d / "data.json"
    f.write_text(json.dumps(payload))
    return str(f)


EIA_CFG = {"route": "x", "series": "RWTC", "commodity_id": "CRUDE", "benchmark": "WTI",
           "currency": "USD", "unit": "barrel", "frequency": "daily"}
FRED_CFG = {"series_id": "PCOPPUSDM", "commodity_id": "COPPER", "benchmark": "Copper",
            "currency": "USD", "unit": "tonne", "frequency": "monthly"}


def test_eia_flatten_and_validate(spark, tmp_path):
    rows = [{"period": "2026-12-01", "series": "RWTC", "value": "70.5"},
            {"period": "2026-12-02", "series": "RWTC", "value": "-5"},
            {"period": "not-a-date", "series": "RWTC", "value": "71"},
            {"period": "2026-12-03", "series": "RWTC", "value": None}]
    path = _write(tmp_path, "b1", [{"series_config": EIA_CFG,
                                    "pages": [{"response": {"data": rows}}]}])
    df = validate(transform_eia(read_json_batches(spark, [path])))
    got = {(r.observation_date.isoformat() if r.observation_date else None): r.reject_reason
           for r in df.collect()}
    assert got["2026-12-01"] is None
    assert got["2026-12-02"] == "non_positive_price"
    assert got[None] == "missing_or_invalid_date"
    assert got["2026-12-03"] == "missing_price"
    assert df.filter(F.col("batch_id") == "b1").count() == 4


def test_fred_missing_value_dot_is_null(spark, tmp_path):
    obs = [{"date": "2026-01-01", "value": "9000.5"}, {"date": "2026-02-01", "value": "."}]
    path = _write(tmp_path, "b2", [{"series_config": FRED_CFG, "metadata": {"seriess": [{}]},
                                    "observations": {"observations": obs}}])
    df = validate(transform_fred(read_json_batches(spark, [path])))
    reasons = {r.observation_date.isoformat(): r.reject_reason for r in df.collect()}
    assert reasons == {"2026-01-01": None, "2026-02-01": "missing_price"}


def test_dedupe_keeps_latest_batch(spark, tmp_path):
    p1 = _write(tmp_path, "b_old", [{"series_config": EIA_CFG, "pages": [{"response": {"data": [
        {"period": "2026-12-01", "series": "RWTC", "value": "70"}]}}]}])
    p2 = _write(tmp_path, "b_new", [{"series_config": EIA_CFG, "pages": [{"response": {"data": [
        {"period": "2026-12-01", "series": "RWTC", "value": "72"}]}}]}])
    df = transform_eia(read_json_batches(spark, [p1, p2]))
    df = df.withColumn("ingested_at", F.when(F.col("batch_id") == "b_new",
                                             F.lit("2026-12-22 10:00:00")).otherwise(
                                             F.lit("2026-12-21 10:00:00")).cast("timestamp"))
    out = dedupe_latest(validate(df).filter(F.col("reject_reason").isNull()))
    assert out.columns == SILVER_COLUMNS
    rows = out.collect()
    assert len(rows) == 1 and rows[0].price == 72.0 and rows[0].batch_id == "b_new"
