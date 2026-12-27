"""Deterministic Evidently drift check for the DVC training snapshot."""

import hashlib
import json
from pathlib import Path

import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset

SOURCE = Path(__file__).resolve().parents[1] / "data/training.jsonl"
COLUMNS = ("available_liquidity", "utilization", "60.net_cash_flow")


def frame(source=SOURCE):
    rows = [json.loads(line) for line in source.read_text().splitlines()[:500]]
    return pd.DataFrame(
        {
            "available_liquidity": [row["available_liquidity"] for row in rows],
            "utilization": [row["utilization"] for row in rows],
            "60.net_cash_flow": [row["60"]["net_cash_flow"] for row in rows],
        }
    )


def scores(reference, current):
    result = Report([DataDriftPreset(method="psi")]).run(current, reference)
    return {
        metric["config"]["column"]: float(metric["value"])
        for metric in result.dict()["metrics"]
        if metric["config"]["type"] == "evidently:metric_v2:ValueDrift"
    }


def evaluate(source=SOURCE):
    reference = frame(source)
    normal = reference.copy()
    shifted = reference.copy()
    shifted["available_liquidity"] += 10000
    shifted["utilization"] += 10
    normal_scores = scores(reference, normal)
    shifted_scores = scores(reference, shifted)
    assert all(value < 0.1 for value in normal_scores.values())
    assert shifted_scores["available_liquidity"] > 0.1
    assert shifted_scores["utilization"] > 0.1
    return {
        "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "reference_rows": len(reference),
        "reference_sha256": hashlib.sha256(
            reference.to_json(orient="records").encode()
        ).hexdigest(),
        "normal_scores": normal_scores,
        "shifted_scores": shifted_scores,
        "detected_shifted_features": sorted(
            name for name, value in shifted_scores.items() if value > 0.1
        ),
    }


if __name__ == "__main__":
    print(json.dumps(evaluate(), sort_keys=True))
