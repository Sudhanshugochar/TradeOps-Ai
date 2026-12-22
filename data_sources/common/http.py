"""Small HTTP helper: retries with backoff and NEVER puts the request URL (and so API keys) in errors."""
import time

import requests


def get_json(url: str, params: dict | None = None, retries: int = 3, timeout: int = 60) -> dict:
    last = {"error": "unknown", "status": None, "body": ""}
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            if resp.status_code >= 500 and attempt < retries - 1:
                time.sleep(2 ** attempt)
                continue
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            response = getattr(exc, "response", None)
            last = {
                "error": type(exc).__name__,
                "status": getattr(response, "status_code", None),
                "body": response.text[:300] if response is not None else "",
            }
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
    return last
