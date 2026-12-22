"""Fetch monthly commodity prices from FRED and land the raw responses in Bronze.

Run from the project root:
    python -m data_sources.commodity_api.fred [days_back]     (default 3650 = 10 years)
Needs FRED_API_KEY in .env
Note: FRED marks missing values with "." - the Silver layer handles those.
"""
import os
import sys
from datetime import date, timedelta

from dotenv import load_dotenv

from data_sources.commodity_api.series_config import FRED_SERIES
from data_sources.common.bronze import upload_raw_batch
from data_sources.common.http import get_json

load_dotenv()

BASE = "https://api.stlouisfed.org/fred"


def fetch_series(cfg: dict, api_key: str, start: str) -> dict:
    common = {"api_key": api_key, "file_type": "json", "series_id": cfg["series_id"]}
    meta = get_json(f"{BASE}/series", common)
    obs = get_json(f"{BASE}/series/observations", {**common, "observation_start": start})
    return {"series_config": cfg, "metadata": meta, "observations": obs}


def main() -> None:
    api_key = os.getenv("FRED_API_KEY")
    if not api_key:
        sys.exit("FRED_API_KEY is missing in .env")
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 3650
    start = (date.today() - timedelta(days=days)).isoformat()

    records, failures, total = [], 0, 0
    for cfg in FRED_SERIES:
        rec = fetch_series(cfg, api_key, start)
        ok = "error" not in rec["observations"] and "error" not in rec["metadata"]
        rows = len(rec["observations"].get("observations", [])) if ok else 0
        failures += 0 if ok else 1
        total += rows
        print(f"  {cfg['series_id']:12} {cfg['commodity_id']:7} rows={rows:4} {'ok' if ok else 'ERROR'}")
        records.append(rec)

    status = "success" if failures == 0 else ("failed" if failures == len(FRED_SERIES) else "partial")
    manifest = upload_raw_batch("commodity_prices", "fred", records, source_ref=BASE,
                                record_count=total, status=status)
    print(f"\nbatch: {manifest['batch_id']} | rows: {total} | status: {status}")
    if status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()
