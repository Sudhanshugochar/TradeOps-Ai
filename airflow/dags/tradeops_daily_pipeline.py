"""Daily pipeline: ingest prices -> Silver (all datasets) -> Gold analytics -> Gold risk engine.

Every Spark job is incremental (it only reads Bronze batches it has not processed yet), so a rerun,
a retry or a backfill is always safe. Spark tasks run one after another on purpose: Delta on S3 is
safe with ONE writer per table, and it keeps memory use low on a laptop.
"""
from datetime import datetime

from airflow.sdk import DAG

from tradeops_common import DEFAULT_ARGS, project_task

SILVER = "python databricks/notebooks/silver"
GOLD = "python databricks/notebooks/gold"

with DAG(
    dag_id="tradeops_daily_pipeline",
    description="Commodity prices -> Bronze -> Silver -> Gold (analytics + risk engine)",
    schedule="0 2 * * *",           # 02:00 UTC every day
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tradeops", "pipeline"],
) as dag:
    ingest_eia = project_task("ingest_eia", "python -m data_sources.commodity_api.eia", timeout_minutes=10)
    ingest_fred = project_task("ingest_fred", "python -m data_sources.commodity_api.fred", timeout_minutes=10)

    silver_commodities = project_task("silver_commodities", f"{SILVER}/transform_commodities.py", timeout_minutes=30)
    silver_weather = project_task("silver_weather", f"{SILVER}/transform_weather.py", timeout_minutes=30)
    silver_logistics = project_task("silver_logistics", f"{SILVER}/transform_logistics.py", timeout_minutes=30)

    gold_analytics = project_task("gold_analytics", f"{GOLD}/analytics_part1.py", timeout_minutes=30)
    gold_risk_engine = project_task("gold_risk_engine", f"{GOLD}/risk_engine.py", timeout_minutes=30)

    # The two price downloads are light and run in parallel; Spark jobs then run one at a time.
    [ingest_eia, ingest_fred] >> silver_commodities >> silver_weather >> silver_logistics
    silver_logistics >> gold_analytics >> gold_risk_engine
