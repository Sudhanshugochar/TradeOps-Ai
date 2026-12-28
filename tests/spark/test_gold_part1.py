import datetime as dt

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from lakehouse.transforms import gold as G  # noqa: E402
from lakehouse.transforms.quality import quality_metrics  # noqa: E402


def _price_rows(series, freq, prices, start=dt.date(2026, 1, 1), step_days=1):
    return [(series, "C", "bench", "eia", freq, start + dt.timedelta(days=i * step_days), p, "USD", "barrel")
            for i, p in enumerate(prices)]


PRICE_COLS = ["series_id", "commodity_id", "benchmark", "source", "frequency", "observation_date",
              "price", "currency", "measurement_unit"]


def test_commodity_changes_and_moving_average(spark):
    rows = _price_rows("D1", "daily", [100.0, 110.0, 121.0, 121.0, 133.1, 146.41])
    df = G.commodity_analytics(spark.createDataFrame(rows, PRICE_COLS))
    out = {r.observation_date.isoformat(): r for r in df.collect()}
    assert out["2026-01-01"].change_1d_pct is None
    assert round(out["2026-01-02"].change_1d_pct, 6) == 10.0
    assert round(out["2026-01-04"].change_1d_pct, 6) == 0.0
    assert round(out["2026-01-06"].change_1w_pct, 6) == 46.41           # 5 periods back = 100
    assert out["2026-01-04"].ma_short is None                           # fewer than 5 observations
    assert round(out["2026-01-05"].ma_short, 4) == round((100 + 110 + 121 + 121 + 133.1) / 5, 4)
    assert out["2026-01-06"].is_latest and not out["2026-01-05"].is_latest
    assert out["2026-01-06"].change_1m_pct is None                      # 21 periods not available yet


def test_monthly_series_uses_monthly_windows(spark):
    prices = [100.0 + i for i in range(14)]
    rows = _price_rows("M1", "monthly", prices, start=dt.date(2025, 1, 1), step_days=31)
    df = G.commodity_analytics(spark.createDataFrame(rows, PRICE_COLS))
    last = df.filter(F.col("is_latest")).collect()[0]
    assert last.change_1d_pct is None and last.change_1w_pct is None
    assert round(last.change_1m_pct, 4) == round((113 / 112 - 1) * 100, 4)
    assert round(last.change_1y_pct, 4) == round((113 / 101 - 1) * 100, 4)   # 12 periods back
    assert last.ma_long_periods == 12 and last.annualized_volatility is not None


SUP_COLS = ["supplier_id", "supplier_name", "country", "commodity_category", "total_orders",
            "delayed_orders", "on_time_delivery_rate", "supplier_performance_score"]


def _ship(i, supplier, status, delay):
    return (f"SH{i}", supplier, status, delay, 1000.0 * i, "A", "B", 100.0)


SHIP_COLS = ["shipment_id", "supplier_id", "status", "delay_hours", "cargo_value",
             "origin_port_id", "destination_port_id", "distance_km"]


def test_supplier_performance(spark):
    suppliers = spark.createDataFrame([
        ("S1", "One", "X", "Energy", 100, 10, 0.9, 90.0),
        ("S2", "Two", "X", "Metals", 100, 30, 0.7, 50.0),
        ("S3", "Three", "X", "Metals", 100, 0, 1.0, 100.0)], SUP_COLS)
    ships = spark.createDataFrame([_ship(1, "S1", "Delivered", 5.0), _ship(2, "S1", "Delivered", -2.0),
                                   _ship(3, "S1", "In Transit", None), _ship(4, "S2", "Delivered", 10.0),
                                   _ship(5, "S2", "Cancelled", None)], SHIP_COLS)
    out = {r.supplier_id: r for r in G.supplier_performance(suppliers, ships).collect()}
    # S1: hist 0.10, observed 1 late of 2 delivered = 0.5, score 90 -> 100*(0.05 + 0.15 + 0.02) = 22
    assert out["S1"].supplier_risk == 22.0 and out["S1"].active_shipments == 1
    assert out["S1"].shipments_total == 3 and out["S1"].shipments_late == 1
    # S2: hist 0.3, observed 1/1 = 1.0, score 50 -> 100*(0.15 + 0.30 + 0.10) = 55
    assert out["S2"].supplier_risk == 55.0 and out["S2"].risk_rank == 1
    # S3 has no shipments: observed falls back to historical -> 100*(0 + 0 + 0) = 0
    assert out["S3"].supplier_risk == 0.0 and out["S3"].shipments_total == 0


def test_shipment_analytics_route_stats(spark):
    ships = spark.createDataFrame([_ship(1, "S1", "Delivered", 10.0), _ship(2, "S1", "Delivered", -4.0),
                                   _ship(3, "S1", "In Transit", None)], SHIP_COLS)
    ports = spark.createDataFrame([("A", "Alpha", "X"), ("B", "Beta", "Y")], ["port_id", "port_name", "country"])
    r = G.shipment_analytics(ships, ports).collect()[0]
    assert r.delivered_shipments == 2 and r.late_shipments == 1 and r.late_rate == 0.5
    assert r.avg_delay_hours == 3.0 and r.avg_late_hours == 10.0
    assert r.origin_port_name == "Alpha" and r.destination_port_name == "Beta"


def test_weather_risk_uses_latest_run_and_flags_missing_waves(spark):
    t0, t1 = dt.datetime(2026, 12, 20, 6), dt.datetime(2026, 12, 22, 6)
    cols = ["port_id", "forecast_issue_time", "forecast_valid_time", "wind_speed_kmh",
            "precipitation_mm", "wave_height_m"]
    rows = [("P1", t0, t0, 200.0, 500.0, 20.0),                       # old run, must be ignored
            ("P1", t1, t1, 40.0, 30.0, 3.0), ("P1", t1, t1 + dt.timedelta(hours=1), 20.0, 10.0, 1.0),
            ("P2", t1, t1, 100.0, 0.0, None)]                         # gale, no wave data
    ports = spark.createDataFrame([("P1", "One", "X"), ("P2", "Two", "Y")], ["port_id", "port_name", "country"])
    out = {r.port_id: r for r in G.weather_risk(spark.createDataFrame(rows, cols), ports).collect()}
    # P1: wind 40/80=50, wave 3/6=50, rain 40/100=40 -> 0.5*50 + 0.35*50 + 0.15*40 = 48.5
    assert out["P1"].weather_risk == 48.5 and out["P1"].forecast_hours == 2
    assert out["P2"].wind_score == 100.0 and out["P2"].weather_risk == 50.0 and out["P2"].wave_data_missing
    assert out["P1"].is_stale is True   # the run is days old by the time the test executes


def test_quality_metrics(spark):
    df = spark.createDataFrame([("a", 10.0), ("a", 20.0), (None, 5.0), ("b", 150.0)], ["k", "score"])
    m = quality_metrics(df, ["k"], {"score": (0, 100)})
    assert m == {"rows": 4, "null_keys": 1, "duplicate_keys": 1, "out_of_range": 1, "passed": False}
    ok = quality_metrics(spark.createDataFrame([("a", 1.0), ("b", 2.0)], ["k", "score"]), ["k"], {"score": (0, 100)})
    assert ok["passed"] is True
