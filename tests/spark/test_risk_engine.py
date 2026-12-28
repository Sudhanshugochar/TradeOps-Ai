import datetime as dt

import pytest

pytest.importorskip("pyspark")

from backend.services.risk_scoring import classify, overall_risk  # noqa: E402
from lakehouse.transforms import risk as R  # noqa: E402

AS_OF = dt.datetime(2026, 12, 22, 6, 0, 0)


def _frames(spark):
    ship_cols = ["shipment_id", "commodity_id", "supplier_id", "origin_port_id", "destination_port_id",
                 "cargo_value", "status", "distance_km", "departure_date", "expected_arrival_date"]
    shipments = spark.createDataFrame([
        ("A", "CRUDE", "S1", "O1", "PD", 1000000.0, "In Transit", 3000.0, dt.datetime(2026, 12, 10), dt.datetime(2026, 12, 21, 6)),
        ("B", "UNMAPPED", "S2", "O1", "PD", 500000.0, "Loading", 1000.0, dt.datetime(2026, 12, 23), dt.datetime(2026, 12, 24, 6)),
        ("C", "CRUDE", "S1", "O1", "PD", 700000.0, "Delivered", 100.0, dt.datetime(2026, 11, 1), dt.datetime(2026, 11, 5)),
        ("D", "CRUDE", "S1", "O1", "P2", 800000.0, "In Transit", 0.0, dt.datetime(2026, 12, 20), dt.datetime(2026, 12, 30)),
    ], ship_cols)
    ports = spark.createDataFrame([("PD", "Dest Port", "X"), ("P2", "Port Two", "X"), ("O1", "Origin", "X")],
                                  ["port_id", "port_name", "country"])
    weather = spark.createDataFrame([("PD", 48.5, dt.datetime(2026, 12, 22, 0), dt.datetime(2026, 12, 25, 0), False)],
                                    ["port_id", "weather_risk", "forecast_start", "forecast_end", "is_stale"])
    suppliers = spark.createDataFrame([("S1", 22.0, 0.10, 0.20), ("S2", 55.0, 0.30, None)],
                                      "supplier_id string, supplier_risk double, historical_late_rate double, observed_late_rate double")
    commodities = spark.createDataFrame([("RBRTE", 0.30, True), ("RBRTE", 9.99, False)],
                                        ["series_id", "annualized_volatility", "is_latest"])
    return shipments, ports, weather, suppliers, commodities


def test_components_and_overall(spark):
    op = {r.shipment_id: r for r in R.operational_risk(*_frames(spark), AS_OF).collect()}
    assert set(op) == {"A", "B", "D"}                               # delivered shipment C is excluded

    a = op["A"]
    # delay: 100*0.2*1.5 = 30 + 24h overdue + 3.0 distance = 57; port: A and B both due within 72h -> 40
    assert (a.weather_risk, a.delay_risk, a.port_risk, a.market_risk, a.supplier_risk) == (48.5, 57.0, 40.0, 50.0, 22.0)
    assert a.overall_risk_score == 46.5 and a.risk_level == "Medium"       # 14.55+14.25+8+7.5+2.2
    assert a.top_risk_factor == "weather" and a.overdue_hours == 24.0
    assert a.missing_factors == "" and a.weather_forecast_stale is False
    assert a.weather_window_matched is False                         # due 21 Dec, before the forecast window starts
    assert a.destination_port_name == "Dest Port" and a.risk_model_version == "heuristic-v1"

    b = op["B"]
    # delay: 100*0.3*1.5 = 45 + 0 overdue + 1.0 = 46; market unmapped -> flagged and counted as 0
    assert (b.delay_risk, b.market_risk, b.supplier_risk) == (46.0, 0.0, 55.0)
    assert b.missing_factors == "market" and b.overall_risk_score == 39.55 and b.risk_level == "Low"
    assert b.weather_window_matched is True                          # due 24 Dec, inside the window

    d = op["D"]
    assert d.missing_factors == "weather" and d.weather_risk == 0.0 and d.port_risk == 0.0
    assert d.weather_window_matched is None or d.weather_window_matched is False


def test_combine_matches_backend_example(spark):
    cols = {"weather_risk": 85.0, "delay_risk": 75.0, "port_risk": 65.0, "market_risk": 50.0, "supplier_risk": 30.0}
    row = R.combine_risk(spark.createDataFrame([cols])).collect()[0]
    expected = overall_risk({"weather": 85, "delay": 75, "port": 65, "market": 50, "supplier": 30})
    assert row.overall_risk_score == expected["overall_risk_score"] == 67.75
    assert row.risk_level == expected["risk_level"] == "Medium"
    assert row.weather_contribution == expected["breakdown"]["weather"] == 25.5


@pytest.mark.parametrize("score", [0.0, 39.99, 40.0, 69.99, 70.0, 100.0])
def test_thresholds_match_backend(spark, score):
    cols = {"weather_risk": score, "delay_risk": score, "port_risk": score, "market_risk": score, "supplier_risk": score}
    assert R.combine_risk(spark.createDataFrame([cols])).collect()[0].risk_level == classify(score)


def test_cargo_exposure_and_executive_metrics(spark):
    op = R.operational_risk(*_frames(spark), AS_OF)
    exp = R.cargo_exposure(op)
    rows = {r.shipment_id: r for r in exp.collect()}
    assert rows["A"].is_delayed is True and rows["A"].cargo_value_delayed == 1000000.0   # 24h overdue
    assert rows["B"].is_delayed is False and rows["B"].cargo_value_delayed == 0.0
    assert rows["A"].delay_cost_3d == 15000.0 and rows["A"].value_change_if_price_moves_10pct == 100000.0

    latest = spark.createDataFrame(
        [("RWTC", 80.0, 1.5, True), ("RBRTE", 85.0, -0.5, True), ("RNGWHHD", 3.6, 2.0, True), ("RWTC", 70.0, 0.0, False)],
        ["series_id", "price", "change_1d_pct", "is_latest"])
    weather = spark.createDataFrame([("PD", 48.5, True), ("P2", 10.0, False)], ["port_id", "weather_risk", "is_stale"])
    m = R.executive_metrics(exp, latest, weather, AS_OF).collect()[0]
    assert m.active_shipments == 3 and m.delayed_shipments == 1
    assert m.total_active_cargo_value == 2300000.0
    assert m.wti_price == 80.0 and m.brent_change_1d_pct == -0.5 and m.henry_hub_price == 3.6
    assert m.stale_weather_ports == 1 and m.ports_with_weather == 2 and m.max_port_weather_risk == 48.5
