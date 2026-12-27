"""Anomaly decision identity must survive the CloudEvents envelope."""

import pytest

from scripts.oci_anomaly_eventing import event_for


def test_event_preserves_decision_identity():
    decision = {
        "simulation_id": "synthetic-1",
        "feature_id": "feature-1",
        "model": "qualified-model",
        "version": "1",
        "anomaly": True,
        "probability": 0.75,
        "provenance": "synthetic",
    }
    event = event_for(decision, "decisions", 0, 7)
    assert event["data"] == decision
    assert event["id"] == "decisions:0:7"
    assert event["type"] == "com.liquiditygraph.anomaly.decision.v1"
    assert event_for(decision, "decisions", 0, 8)["id"] != event["id"]


def test_event_rejects_missing_identity_and_non_synthetic_data():
    with pytest.raises(ValueError, match="missing"):
        event_for({}, "decisions", 0, 0)
    with pytest.raises(ValueError, match="synthetic"):
        event_for(
            {
                "simulation_id": "s",
                "feature_id": "f",
                "model": "m",
                "version": "1",
                "anomaly": True,
            },
            "decisions",
            0,
            0,
        )
