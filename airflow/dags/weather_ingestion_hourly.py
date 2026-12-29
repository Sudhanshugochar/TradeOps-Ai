"""Hourly weather ingestion into the Bronze layer (append-only: each run is a new batch)."""
from datetime import datetime

from airflow.sdk import DAG

from tradeops_common import DEFAULT_ARGS, project_task

with DAG(
    dag_id="weather_ingestion_hourly",
    description="Open-Meteo forecasts for 9 ports -> S3 Bronze (one batch per run)",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tradeops", "bronze", "weather"],
) as dag:
    project_task("ingest_weather", "python -m data_sources.weather_api.open_meteo", timeout_minutes=10)
