"""Fetch daily energy spot prices from the EIA API v2 and land the raw responses in Bronze.

Run from the project root:
    python -m data_sources.commodity_api.eia [days_back]     (default 1825 = 5 years)
Needs EIA_API_KEY in .env
"""
import os
import sys
from datetime import date, timedelta

from dotenv import load_dotenv

from data_sources.commodity_api.series_config import EIA_SERIES
from data_sources.common.bronze import upload_raw_batch
from data_sources.common.http import get_json

load_dotenv()

BASE = "https://api.eia.gov/v2"
PAGE = 5000  # EIA returns at most 5000 rows per request


def fetch_series(cfg: dict, api_key: str, start: str) -> list:
    pages, offset = [], 0
    while True:
        params = {
            "api_key": api_key,
            "frequency": cfg["frequency"],
            "data[0]": "value",
            "facets[series][]": cfg["series"],
            "start": start,
            "sort[0][column]": "period",
            "sort[0][direction]": "asc",
            "offset": offset,
            "length": PAGE,
        }
        resp = get_json(f"{BASE}/{cfg['route']}/data/", params)
        pages.append(resp)
        if "error" in resp:
            break
        rows = resp.get("response", {}).get("data", [])
        if len(rows) < PAGE:
            break
        offset += PAGE
    return pages


def count_rows(pages: list) -> int:
    return sum(len(p.get("response", {}).get("data", [])) for p in pages if "error" not in p)


def main() -> None:
    api_key = os.getenv("EIA_API_KEY")
    if not api_key:
        sys.exit("EIA_API_KEY is missing in .env")
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 1825
    start = (date.today() - timedelta(days=days)).isoformat()

    records, failures, total = [], 0, 0
    for cfg in EIA_SERIES:
        pages = fetch_series(cfg, api_key, start)
        ok = all("error" not in p for p in pages)
        rows = count_rows(pages)
        failures += 0 if ok else 1
        total += rows
        detail = "" if ok else f"  {pages[-1].get('status')} {pages[-1].get('body', '')[:120]}"
        print(f"  {cfg['series']:8} {cfg['benchmark']:22} rows={rows:5} {'ok' if ok else 'ERROR'}{detail}")
        records.append({"series_config": cfg, "pages": pages})

    status = "success" if failures == 0 else ("failed" if failures == len(EIA_SERIES) else "partial")
    manifest = upload_raw_batch("commodity_prices", "eia", records, source_ref=BASE,
                                record_count=total, status=status)
    print(f"\nbatch: {manifest['batch_id']} | rows: {total} | status: {status}")
    if status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()
