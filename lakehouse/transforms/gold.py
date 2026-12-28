"""Gold transforms: business-ready analytics built from Silver tables."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ACTIVE_EXCLUDED = ["Delivered", "Cancelled"]

# periods per window: (short MA, long MA, annualisation factor, change lags)
FREQ_PARAMS = {
    "daily": {"short": 5, "long": 20, "ann": 252, "lags": {"1d": 1, "1w": 5, "1m": 21, "1y": 252}},
    "monthly": {"short": 3, "long": 12, "ann": 12, "lags": {"1m": 1, "1y": 12}},
}
CHANGE_COLS = ["change_1d_pct", "change_1w_pct", "change_1m_pct", "change_1y_pct"]


def _commodity_for_frequency(df: DataFrame, p: dict) -> DataFrame:
    w = Window.partitionBy("series_id").orderBy("observation_date")
    d = (df.withColumn("n", F.row_number().over(w))
           .withColumn("prev_price", F.lag("price", 1).over(w))
           .withColumn("log_return", F.log(F.col("price") / F.col("prev_price"))))
    for label, lag in p["lags"].items():
        d = d.withColumn(f"change_{label}_pct",
                         (F.col("price") / F.lag("price", lag).over(w) - 1) * 100)
    for col in CHANGE_COLS:
        if col not in d.columns:
            d = d.withColumn(col, F.lit(None).cast("double"))
    ws, wl = w.rowsBetween(-(p["short"] - 1), 0), w.rowsBetween(-(p["long"] - 1), 0)
    vol = F.stddev_samp("log_return").over(wl)
    mean_ret = F.avg("log_return").over(wl)
    d = (d.withColumn("ma_short", F.when(F.col("n") >= p["short"], F.avg("price").over(ws)))
          .withColumn("ma_long", F.when(F.col("n") >= p["long"], F.avg("price").over(wl)))
          .withColumn("_vol", F.when(F.col("n") > p["long"], vol))
          .withColumn("annualized_volatility", F.col("_vol") * F.sqrt(F.lit(float(p["ann"]))))
          .withColumn("return_zscore", (F.col("log_return") - F.when(F.col("n") > p["long"], mean_ret))
                      / F.col("_vol"))
          .withColumn("ma_short_periods", F.lit(p["short"]))
          .withColumn("ma_long_periods", F.lit(p["long"])))
    return d


def commodity_analytics(prices: DataFrame) -> DataFrame:
    """Daily/weekly/monthly/yearly % change, moving averages, volatility and a return z-score
    per price series. Series are processed by frequency because 'a week' means different things."""
    parts = []
    for freq, p in FREQ_PARAMS.items():
        sub = prices.filter(F.col("frequency") == freq)
        parts.append(_commodity_for_frequency(sub, p))
    out = parts[0]
    for extra in parts[1:]:
        out = out.unionByName(extra)
    latest = Window.partitionBy("series_id").orderBy(F.col("observation_date").desc())
    return (out.withColumn("is_latest", F.row_number().over(latest) == 1)
               .select("series_id", "commodity_id", "benchmark", "source", "frequency",
                       "observation_date", "price", "currency", "measurement_unit",
                       *CHANGE_COLS, "ma_short", "ma_short_periods", "ma_long", "ma_long_periods",
                       "annualized_volatility", "return_zscore", "is_latest"))


def supplier_performance(suppliers: DataFrame, shipments: DataFrame) -> DataFrame:
    """Blend each supplier's historical record with what we observed in our own shipments.
    supplier_risk (0-100) = 100 * (0.5 * historical late rate + 0.3 * observed late rate
                                   + 0.2 * (1 - performance score / 100))   [project assumption]"""
    delivered = F.col("status") == "Delivered"
    late = delivered & (F.col("delay_hours") > 0)
    obs = shipments.groupBy("supplier_id").agg(
        F.count("*").alias("shipments_total"),
        F.sum(F.when(delivered, 1).otherwise(0)).alias("shipments_delivered"),
        F.sum(F.when(late, 1).otherwise(0)).alias("shipments_late"),
        F.round(F.avg(F.when(late, F.col("delay_hours"))), 2).alias("avg_late_hours"),
        F.sum(F.when(~F.col("status").isin(*ACTIVE_EXCLUDED), 1).otherwise(0)).alias("active_shipments"),
        F.round(F.sum("cargo_value"), 2).alias("cargo_value_total"))
    j = suppliers.join(obs, "supplier_id", "left")
    hist = F.col("delayed_orders") / F.col("total_orders")
    observed = F.when(F.col("shipments_delivered") > 0,
                      F.col("shipments_late") / F.col("shipments_delivered"))
    risk = 100 * (0.5 * hist + 0.3 * F.coalesce(observed, hist)
                  + 0.2 * (1 - F.col("supplier_performance_score") / 100))
    j = (j.withColumn("historical_late_rate", F.round(hist, 4))
          .withColumn("observed_late_rate", F.round(observed, 4))
          .withColumn("supplier_risk", F.round(F.greatest(F.lit(0.0), F.least(F.lit(100.0), risk)), 2)))
    for c in ("shipments_total", "shipments_delivered", "shipments_late", "active_shipments"):
        j = j.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    rank = Window.orderBy(F.col("supplier_risk").desc())
    return (j.withColumn("risk_rank", F.rank().over(rank))
             .select("supplier_id", "supplier_name", "country", "commodity_category",
                     "supplier_performance_score", "on_time_delivery_rate", "historical_late_rate",
                     "shipments_total", "shipments_delivered", "shipments_late", "observed_late_rate",
                     "avg_late_hours", "active_shipments", "cargo_value_total",
                     "supplier_risk", "risk_rank"))


def shipment_analytics(shipments: DataFrame, ports: DataFrame) -> DataFrame:
    """Delay statistics per route (origin -> destination) from delivered shipments."""
    done = shipments.filter(F.col("status") == "Delivered")
    late = F.col("delay_hours") > 0
    stats = done.groupBy("origin_port_id", "destination_port_id").agg(
        F.count("*").alias("delivered_shipments"),
        F.sum(F.when(late, 1).otherwise(0)).alias("late_shipments"),
        F.round(F.avg("delay_hours"), 2).alias("avg_delay_hours"),
        F.round(F.avg(F.when(late, F.col("delay_hours"))), 2).alias("avg_late_hours"),
        F.round(F.expr("percentile_approx(delay_hours, 0.9)"), 2).alias("p90_delay_hours"),
        F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
        F.round(F.sum("cargo_value"), 2).alias("cargo_value_delivered"))
    stats = stats.withColumn("late_rate", F.round(F.col("late_shipments") / F.col("delivered_shipments"), 4))
    o = ports.select(F.col("port_id").alias("origin_port_id"), F.col("port_name").alias("origin_port_name"))
    d = ports.select(F.col("port_id").alias("destination_port_id"),
                     F.col("port_name").alias("destination_port_name"))
    return stats.join(o, "origin_port_id", "left").join(d, "destination_port_id", "left")


# --- weather risk (thresholds are project assumptions, documented in the README) ---
GALE_WIND_KMH = 80.0       # about Beaufort 9
SEVERE_WAVE_M = 6.0
HEAVY_RAIN_MM_72H = 100.0
STALE_AFTER_HOURS = 6


def weather_risk(forecasts: DataFrame, ports: DataFrame) -> DataFrame:
    """Per port, from the most recent forecast run:
    weather_risk = 0.5 * wind score + 0.35 * wave score + 0.15 * rain score (each 0-100)."""
    w = Window.partitionBy("port_id")
    latest = (forecasts.withColumn("_latest", F.max("forecast_issue_time").over(w))
                       .filter(F.col("forecast_issue_time") == F.col("_latest")))
    agg = latest.groupBy("port_id", "forecast_issue_time").agg(
        F.round(F.max("wind_speed_kmh"), 1).alias("max_wind_kmh"),
        F.round(F.sum("precipitation_mm"), 1).alias("total_rain_mm"),
        F.round(F.max("wave_height_m"), 2).alias("max_wave_m"),
        F.min("forecast_valid_time").alias("forecast_start"),
        F.max("forecast_valid_time").alias("forecast_end"),
        F.count("*").alias("forecast_hours"))
    clip = lambda x: F.least(F.lit(100.0), F.greatest(F.lit(0.0), x))  # noqa: E731
    wind = clip(F.coalesce(F.col("max_wind_kmh"), F.lit(0.0)) / GALE_WIND_KMH * 100)
    wave = clip(F.coalesce(F.col("max_wave_m"), F.lit(0.0)) / SEVERE_WAVE_M * 100)
    rain = clip(F.coalesce(F.col("total_rain_mm"), F.lit(0.0)) / HEAVY_RAIN_MM_72H * 100)
    out = (agg.withColumn("wind_score", F.round(wind, 2))
              .withColumn("wave_score", F.round(wave, 2))
              .withColumn("rain_score", F.round(rain, 2))
              .withColumn("weather_risk", F.round(0.5 * wind + 0.35 * wave + 0.15 * rain, 2))
              .withColumn("wave_data_missing", F.col("max_wave_m").isNull())
              .withColumn("computed_at", F.current_timestamp())
              .withColumn("forecast_age_hours",
                          F.round((F.unix_timestamp("computed_at") - F.unix_timestamp("forecast_issue_time")) / 3600, 1))
              .withColumn("is_stale", F.col("forecast_age_hours") > STALE_AFTER_HOURS))
    names = ports.select("port_id", "port_name", "country")
    return out.join(names, "port_id", "left").select(
        "port_id", "port_name", "country", "forecast_issue_time", "forecast_start", "forecast_end",
        "forecast_hours", "max_wind_kmh", "total_rain_mm", "max_wave_m", "wind_score", "wave_score",
        "rain_score", "weather_risk", "wave_data_missing", "forecast_age_hours", "is_stale", "computed_at")
