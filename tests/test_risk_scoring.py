import pytest
from backend.services.risk_scoring import overall_risk

def test_doc_example():
    r = overall_risk({"weather": 85, "delay": 75, "port": 65, "market": 50, "supplier": 30})
    assert r["overall_risk_score"] == 67.75
    assert r["risk_level"] == "Medium"

def test_out_of_range():
    with pytest.raises(ValueError):
        overall_risk({"weather": 120, "delay": 0, "port": 0, "market": 0, "supplier": 0})
