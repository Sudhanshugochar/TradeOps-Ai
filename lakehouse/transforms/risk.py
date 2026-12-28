"""The risk engine: per-shipment risk scores, cargo exposure and executive KPIs (Gold layer).

The five factor scores are normalised to 0-100 and combined with the SAME weights and thresholds as
backend/services/risk_scoring.py (single source of truth). Delay, port and market scoring below are
documented project assumptions (risk_model_version 'heuristic-v1'); the ML delay model replaces the
delay heuristic in the ML stage.
"""
from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from backend.services.risk_scoring import DEFAULT_WEIGHTS

ACTIVE_EXCLUDED = ["Delivered", "Cancelled"]
LOW_MAX, MEDIUM_MAX = 40.0, 70.0                # Low < 40 <= Medium < 70 <= High
RISK_MODEL_VERSION = "heuristic-v1"
PRIMARY_SERIES = {"CRUDE": "RBRTE", "LNG": "PNGASJPUSDM", "COAL": "PCOALAUUSDM", "COPPER": "PCOPPUSDM",
                  "ALUM": "PALUMUSDM", "ZINC": "PZINCUSDM", "NICKEL": "PNICKUSDM"}
VOL_FOR_MAX_RISK = 0.60        # 60% annualised volatility -> market risk 100
PORT_RISK_PER_INBOUND = 20.0   # congestion proxy: 5 active arrivals within 72h -> port risk 100
INBOUND_WINDOW_HOURS = 72
DAILY_DELAY_COST_USD = 5000.0  # illustrative scenario cost from the project brief


def _clip(x):
    return F.least(F.lit(100.0), F.greatest(F.lit(0.0), x))


def risk_components(shipments: DataFrame, ports: DataFrame, weather: DataFrame, suppliers: DataFrame,
                    commodity_latest: DataFrame, as_of: datetime) -> DataFrame:
    """Adds weather/delay/port/market/supplier risk (0-100) for every ACTIVE shipment."""
    asof = F.lit(as_of).cast("timestamp")
    cutoff = F.lit(as_of + timedelta(hours=INBOUND_WINDOW_HOURS)).cast("timestamp")
    active = shipments.filter(~F.col("status").isin(*ACTIVE_EXCLUDED))

    inbound = (active.filter(F.col("expected_arrival_date") <= cutoff)
                     .groupBy(F.col("destination_port_id").alias("_ip"))
                     .agg(F.count("*").alias("inbound_72h")))
    w = weather.select(F.col("port_id").alias("_wp"), F.col("weather_risk").alias("_weather_risk"),
                       F.col("forecast_start").alias("_fs"), F.col("forecast_end").alias("_fe"),
                       F.col("is_stale").alias("weather_forecast_stale"))
    s = suppliers.select(F.col("supplier_id").alias("_sid"), F.col("supplier_risk").alias("_supplier_risk"),
                         F.col("historical_late_rate").alias("_hist"), F.col("observed_late_rate").alias("_obs"))
    mapping = F.create_map(*[F.lit(x) for kv in PRIMARY_SERIES.items() for x in kv])
    m = (commodity_latest.filter(F.col("is_latest"))
                         .select(F.col("series_id").alias("_series"), F.col("annualized_volatility").alias("_vol")))
    pn = ports.select(F.col("port_id").alias("_pn"), F.col("port_name").alias("destination_port_name"))
    po = ports.select(F.col("port_id").alias("_po"), F.col("port_name").alias("origin_port_name"))

    d = (active.withColumn("_primary_series", mapping[F.col("commodity_id")])
               .join(inbound, F.col("destination_port_id") == F.col("_ip"), "left")
               .join(w, F.col("destination_port_id") == F.col("_wp"), "left")
               .join(s, F.col("supplier_id") == F.col("_sid"), "left")
               .join(m, F.col("_primary_series") == F.col("_series"), "left")
               .join(pn, F.col("destination_port_id") == F.col("_pn"), "left")
               .join(po, F.col("origin_port_id") == F.col("_po"), "left"))

    overdue = F.greatest(F.lit(0.0), (F.unix_timestamp(asof) - F.unix_timestamp("expected_arrival_date")) / 3600.0)
    late_rate = F.coalesce(F.col("_obs"), F.col("_hist"), F.lit(0.0))
    distance_factor = F.least(F.lit(20.0), F.coalesce(F.col("distance_km"), F.lit(0.0)) / 1000.0)
    market = F.when(F.col("_vol").isNotNull(), _clip(F.col("_vol") / VOL_FOR_MAX_RISK * 100))

    d = (d.withColumn("as_of", asof)
          .withColumn("overdue_hours", F.round(overdue, 1))
          .withColumn("weather_risk", F.col("_weather_risk"))
          .withColumn("delay_risk", _clip(100 * late_rate * 1.5 + overdue + distance_factor))
          .withColumn("port_risk", _clip(F.coalesce(F.col("inbound_72h"), F.lit(0)) * PORT_RISK_PER_INBOUND))
          .withColumn("market_risk", market)
          .withColumn("supplier_risk", F.col("_supplier_risk"))
          .withColumn("weather_window_matched",
                      (F.col("expected_arrival_date") >= F.col("_fs")) & (F.col("expected_arrival_date") <= F.col("_fe"))))
    d = d.withColumn("missing_factors", F.concat_ws(
        ",", F.when(F.col("weather_risk").isNull(), "weather"),
        F.when(F.col("market_risk").isNull(), "market"),
        F.when(F.col("supplier_risk").isNull(), "supplier")))
    for c in ("weather_risk", "market_risk", "supplier_risk"):      # after flagging, missing counts as 0
        d = d.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))
    for c in ("weather_risk", "delay_risk", "port_risk", "market_risk", "supplier_risk"):
        d = d.withColumn(c, F.round(F.col(c), 2))
    return d


def combine_risk(df: DataFrame) -> DataFrame:
    """overall = sum(factor * weight); adds level, weighted contributions and the top factor."""
    raw = sum((F.col(f"{k}_risk") * wt for k, wt in DEFAULT_WEIGHTS.items()), F.lit(0.0))
    df = df.withColumn("overall_risk_score", F.round(raw, 2))
    for k, wt in DEFAULT_WEIGHTS.items():
        df = df.withColumn(f"{k}_contribution", F.round(F.col(f"{k}_risk") * wt, 2))
    score = F.col("overall_risk_score")
    df = df.withColumn("risk_level", F.when(score < LOW_MAX, "Low").when(score < MEDIUM_MAX, "Medium").otherwise("High"))
    contribs = [F.col(f"{k}_contribution") for k in DEFAULT_WEIGHTS]
    top = F.greatest(*contribs)
    expr = None
    for k in DEFAULT_WEIGHTS:
        cond = F.col(f"{k}_contribution") == top
        expr = F.when(cond, k) if expr is None else expr.when(cond, k)
    return (df.withColumn("top_risk_factor", expr)
              .withColumn("risk_model_version", F.lit(RISK_MODEL_VERSION))
              .withColumn("calculation_timestamp", F.current_timestamp()))


OPERATIONAL_RISK_COLUMNS = [
    "shipment_id", "as_of", "commodity_id", "supplier_id", "origin_port_id", "origin_port_name",
    "destination_port_id", "destination_port_name", "status", "departure_date", "expected_arrival_date",
    "overdue_hours", "cargo_value", "weather_risk", "delay_risk", "port_risk", "market_risk",
    "supplier_risk", "overall_risk_score", "risk_level", "weather_contribution", "delay_contribution",
    "port_contribution", "market_contribution", "supplier_contribution", "top_risk_factor",
    "missing_factors", "weather_window_matched", "weather_forecast_stale", "risk_model_version",
    "calculation_timestamp"]
RISK_RANGES = {c: (0, 100) for c in ("weather_risk", "delay_risk", "port_risk", "market_risk",
                                     "supplier_risk", "overall_risk_score")}


def operational_risk(shipments, ports, weather, suppliers, commodity_latest, as_of: datetime) -> DataFrame:
    return combine_risk(risk_components(shipments, ports, weather, suppliers, commodity_latest, as_of)) \
        .select(*OPERATIONAL_RISK_COLUMNS)


def cargo_exposure(op: DataFrame) -> DataFrame:
    """Cargo value at risk and illustrative delay-cost scenarios. Exposure is NOT an expected loss."""
    cargo = F.col("cargo_value")
    is_high = F.col("risk_level") == "High"
    is_delayed = (F.col("status") == "Delayed") | (F.col("overdue_hours") > 0)
    out = (op.select("shipment_id", "as_of", "commodity_id", "supplier_id", "origin_port_id",
                     "destination_port_id", "status", "expected_arrival_date", "overdue_hours",
                     "cargo_value", "overall_risk_score", "risk_level")
             .withColumn("is_high_risk", is_high)
             .withColumn("is_delayed", is_delayed)
             .withColumn("cargo_value_high_risk", F.when(is_high, cargo).otherwise(F.lit(0.0)))
             .withColumn("cargo_value_delayed", F.when(is_delayed, cargo).otherwise(F.lit(0.0)))
             .withColumn("assumed_daily_delay_cost", F.lit(DAILY_DELAY_COST_USD)))
    for days in (1, 3, 7):
        out = out.withColumn(f"delay_cost_{days}d", F.col("assumed_daily_delay_cost") * days)
    return (out.withColumn("value_change_if_price_moves_10pct", F.round(cargo * 0.10, 2))
               .withColumn("assumptions", F.lit(
                   "Illustrative: $5,000 per day of delay; exposure is cargo value at risk, not an expected loss.")))


def executive_metrics(exposure: DataFrame, commodity_latest: DataFrame, weather: DataFrame,
                      as_of: datetime) -> DataFrame:
    """One-row KPI summary for the dashboard."""
    zero = F.lit(0)
    agg = exposure.agg(
        F.count("*").alias("active_shipments"),
        F.coalesce(F.sum(F.col("is_delayed").cast("int")), zero).alias("delayed_shipments"),
        F.coalesce(F.sum(F.col("is_high_risk").cast("int")), zero).alias("high_risk_shipments"),
        F.coalesce(F.sum((F.col("risk_level") == "Medium").cast("int")), zero).alias("medium_risk_shipments"),
        F.round(F.coalesce(F.sum("cargo_value"), F.lit(0.0)), 2).alias("total_active_cargo_value"),
        F.round(F.coalesce(F.sum("cargo_value_high_risk"), F.lit(0.0)), 2).alias("high_risk_cargo_value"),
        F.round(F.coalesce(F.sum("cargo_value_delayed"), F.lit(0.0)), 2).alias("delayed_cargo_value"),
        F.round(F.avg("overall_risk_score"), 2).alias("avg_risk_score"))
    latest = commodity_latest.filter(F.col("is_latest"))

    def pick(series, col):
        return F.max(F.when(F.col("series_id") == series, F.col(col)))
    prices = latest.agg(
        F.round(pick("RWTC", "price"), 2).alias("wti_price"), F.round(pick("RWTC", "change_1d_pct"), 2).alias("wti_change_1d_pct"),
        F.round(pick("RBRTE", "price"), 2).alias("brent_price"), F.round(pick("RBRTE", "change_1d_pct"), 2).alias("brent_change_1d_pct"),
        F.round(pick("RNGWHHD", "price"), 2).alias("henry_hub_price"), F.round(pick("RNGWHHD", "change_1d_pct"), 2).alias("henry_hub_change_1d_pct"))
    wx = weather.agg(
        F.coalesce(F.sum(F.col("is_stale").cast("int")), zero).alias("stale_weather_ports"),
        F.count("*").alias("ports_with_weather"),
        F.round(F.max("weather_risk"), 2).alias("max_port_weather_risk"))
    return (agg.crossJoin(prices).crossJoin(wx)
               .withColumn("as_of", F.lit(as_of).cast("timestamp"))
               .withColumn("computed_at", F.current_timestamp()))
