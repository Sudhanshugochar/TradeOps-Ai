DEFAULT_WEIGHTS = {
    "weather": 0.30, "delay": 0.25, "port": 0.20,
    "market": 0.15, "supplier": 0.10,
}

def classify(score: float) -> str:
    if score < 40:
        return "Low"
    if score < 70:
        return "Medium"
    return "High"

def overall_risk(scores: dict, weights: dict = DEFAULT_WEIGHTS) -> dict:
    assert abs(sum(weights.values()) - 1.0) < 1e-9, "weights must sum to 1"
    for k, v in scores.items():
        if not 0 <= v <= 100:
            raise ValueError(f"{k} risk must be 0-100, got {v}")
    total = round(sum(scores[k] * weights[k] for k in weights), 2)
    return {
        "overall_risk_score": total,
        "risk_level": classify(total),
        "breakdown": {k: round(scores[k] * weights[k], 2) for k in weights},
    }
