import requests

from data_sources.commodity_api import eia, fred
from data_sources.commodity_api.series_config import EIA_SERIES, FRED_SERIES
from data_sources.common import http


def test_http_error_does_not_leak_api_key(monkeypatch):
    def boom(url, params=None, timeout=None):
        raise requests.ConnectionError("failed https://x?api_key=SECRET123")

    monkeypatch.setattr(http.requests, "get", boom)
    monkeypatch.setattr(http.time, "sleep", lambda s: None)
    out = http.get_json("https://x", {"api_key": "SECRET123"})
    assert "error" in out and "SECRET123" not in str(out)


def test_series_config_has_required_fields():
    required = {"commodity_id", "commodity_name", "category", "benchmark", "currency", "unit", "frequency"}
    for cfg in EIA_SERIES + FRED_SERIES:
        assert required <= set(cfg)


def test_eia_pagination(monkeypatch):
    calls = []

    def fake_get_json(url, params=None, **kw):
        calls.append(params["offset"])
        n = eia.PAGE if params["offset"] == 0 else 10
        return {"response": {"data": [{"value": "1"}] * n}}

    monkeypatch.setattr(eia, "get_json", fake_get_json)
    pages = eia.fetch_series(EIA_SERIES[0], "k", "2020-01-01")
    assert calls == [0, eia.PAGE] and eia.count_rows(pages) == eia.PAGE + 10


def test_fred_fetch_collects_metadata_and_observations(monkeypatch):
    def fake_get_json(url, params=None, **kw):
        if url.endswith("/series"):
            return {"seriess": [{"id": params["series_id"], "units": "USD"}]}
        return {"observations": [{"date": "2024-01-01", "value": "1.0"}]}

    monkeypatch.setattr(fred, "get_json", fake_get_json)
    rec = fred.fetch_series(FRED_SERIES[0], "k", "2020-01-01")
    assert rec["metadata"]["seriess"] and len(rec["observations"]["observations"]) == 1
