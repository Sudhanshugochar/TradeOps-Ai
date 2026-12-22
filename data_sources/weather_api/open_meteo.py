"""Fetch port weather (forecast + marine) from Open-Meteo and land it in Bronze.

Run from the project root:  python -m data_sources.weather_api.open_meteo
No API key needed.
"""
import time

import requests

from data_sources.common.bronze import upload_raw_batch
from data_sources.common.ports import PORTS

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
MARINE_URL = "https://marine-api.open-meteo.com/v1/marine"


def fetch(url: str, params: dict, retries: int = 3) -> dict:
    """GET with simple exponential backoff. Returns {'error': ...} instead of raising."""
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == retries - 1:
                return {"error": str(exc)}
            time.sleep(2 ** attempt)
    return {"error": "unknown"}


def main() -> None:
    records = []
    errors = 0
    for port in PORTS:
        coords = {"latitude": port["latitude"], "longitude": port["longitude"],
                  "timezone": "UTC", "forecast_days": 3}
        forecast = fetch(FORECAST_URL, {
            **coords,
            "current": "temperature_2m,wind_speed_10m,precipitation",
            "hourly": "temperature_2m,precipitation,wind_speed_10m,visibility",
        })
        marine = fetch(MARINE_URL, {**coords, "hourly": "wave_height"})
        if "error" in forecast:
            errors += 1
        records.append({
            "port_id": port["port_id"],
            "latitude": port["latitude"],
            "longitude": port["longitude"],
            "forecast": forecast,
            "marine": marine,
        })
        print(f"  {port['port_id']:6} forecast={'ERR' if 'error' in forecast else 'ok'}"
              f"  marine={'ERR' if 'error' in marine else 'ok'}")

    status = "success" if errors == 0 else "partial"
    manifest = upload_raw_batch("weather", "open-meteo", records,
                                source_ref=FORECAST_URL, record_count=len(records), status=status)
    print("\nbatch:", manifest["batch_id"])
    print("saved to:", manifest["data_key"], "| status:", status)


if __name__ == "__main__":
    main()
