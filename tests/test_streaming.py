"""Versioned streaming output contract, independent of the runtime."""

import json

import pytest

from liquiditygraph.streaming import decode_feature


def test_feature_record_rejects_invalid_financial_values():
    record = {
        "schema_version": 1,
        "window_convention": "(t-window,t]",
        "feature_id": "s:a:1767225660000",
        "simulation_id": "s",
        "institution_id": "a",
        "prediction_timestamp": "2026-01-01T00:01:00Z",
        "available_liquidity": 100,
        "utilization": 0.0,
        "provenance": "synthetic",
        "windows": {
            str(w): {
                "incoming": 0,
                "outgoing": 0,
                "net_cash_flow": 0,
                "rolling_net_outflow": 0,
                "transaction_count": 0,
                "rejected_ratio": 0.0,
                "volatility": 0.0,
            }
            for w in (60, 300, 900, 3600)
        },
    }
    assert decode_feature(json.dumps(record).encode())["available_liquidity"] == 100
    for field, value in [
        ("available_liquidity", 1.5),
        ("window_convention", "[t-window,t)"),
        ("schema_version", 2),
        ("prediction_timestamp", "2026-01-01"),
    ]:
        bad = {**record, field: value}
        with pytest.raises(ValueError):
            decode_feature(json.dumps(bad).encode())
    record["windows"]["60"]["net_cash_flow"] = 1
    with pytest.raises(ValueError):
        decode_feature(json.dumps(record).encode())
