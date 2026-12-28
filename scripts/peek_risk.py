from pyspark.sql import functions as F
from lakehouse.paths import gold_path
from lakehouse.spark_session import get_spark

spark = get_spark("peek2")
g = lambda t: spark.read.format("delta").load(gold_path(t))
op = g("operational_risk")
print("=== risk level distribution ===")
op.groupBy("risk_level").agg(F.count("*").alias("shipments"), F.round(F.sum("cargo_value"), 0).alias("cargo_value")).orderBy("risk_level").show()
print("=== top 8 riskiest shipments ===")
op.select("shipment_id", "commodity_id", "destination_port_name", "status", "overall_risk_score", "risk_level",
          "top_risk_factor", "overdue_hours", "missing_factors").orderBy(F.desc("overall_risk_score")).show(8, truncate=False)
print("=== SH003 (LNG, Ras Laffan -> Dahej) ===")
op.filter("shipment_id = 'SH003'").show(vertical=True, truncate=False)
g("cargo_exposure").filter("shipment_id = 'SH003'").select(
    "cargo_value", "risk_level", "delay_cost_1d", "delay_cost_3d", "delay_cost_7d", "assumptions").show(vertical=True, truncate=False)
print("=== executive metrics ===")
g("executive_metrics").show(vertical=True, truncate=False)
