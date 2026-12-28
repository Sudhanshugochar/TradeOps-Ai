import sys
from pyspark.sql import functions as F
from lakehouse.paths import gold_path
from lakehouse.spark_session import get_spark

spark = get_spark("peek")
g = lambda t: spark.read.format("delta").load(gold_path(t))
print("=== latest price move per series ===")
(g("commodity_analytics").filter("is_latest").select("series_id", "observation_date", "price",
    F.round("change_1d_pct", 2).alias("d%"), F.round("change_1m_pct", 2).alias("m%"),
    F.round("annualized_volatility", 3).alias("vol"), F.round("return_zscore", 2).alias("z"))
    .orderBy("series_id").show(truncate=False))
print("=== 5 riskiest suppliers ===")
g("supplier_performance").select("supplier_id", "supplier_name", "supplier_risk", "shipments_total",
    "observed_late_rate").orderBy(F.desc("supplier_risk")).show(5, truncate=False)
print("=== weather risk by port ===")
g("weather_risk").select("port_name", "max_wind_kmh", "max_wave_m", "total_rain_mm", "weather_risk",
    "forecast_age_hours", "is_stale").orderBy(F.desc("weather_risk")).show(truncate=False)
