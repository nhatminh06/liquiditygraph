from datetime import UTC, datetime, timedelta

import pytest

from liquiditygraph.batch import feature_oracle, feature_sql, reconcile
from liquiditygraph.features import features
from liquiditygraph.finance import Transaction

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def event(identifier, seconds, sender, receiver, amount, outcome="settled"):
    return Transaction(
        identifier,
        1,
        NOW + timedelta(seconds=seconds),
        sender,
        receiver,
        amount,
        "USD",
        "payment",
        outcome,
        "normal",
    )


def test_dedup_reconciliation():
    a = event("a", 0, "a", "b", 30)
    b = event("b", 60, "b", "a", 10)
    rows, balances = reconcile([a, a, b], {"a": 100, "b": 100})
    assert len(rows) == 2 and balances == {"a": 80, "b": 120}
    with pytest.raises(ValueError):
        reconcile([a, event("a", 0, "a", "b", 31)], {"a": 100, "b": 100})
    with pytest.raises(ValueError):
        reconcile([event("a", 0, "unknown", "b", 1)], {"a": 100, "b": 100})
    with pytest.raises(ValueError):
        reconcile([event("a", 0, "a", "b", 101)], {"a": 100, "b": 100})


def test_independent_window_oracle():
    events = [
        event("a", 0, "a", "b", 30),
        event("b", 60, "b", "a", 10),
        event("c", 60, "a", "b", 200, "rejected_insufficient_liquidity"),
        event("d", 61, "a", "b", 5),
    ]
    initial = {"a": 100, "b": 100}
    point = NOW + timedelta(seconds=60)
    oracle = feature_oracle(events, initial, point)
    assert oracle[0]["available_liquidity"] == 80
    assert oracle[0]["60"]["incoming"] == 10 and oracle[0]["60"]["outgoing"] == 0
    assert oracle[0]["60"]["rejected_ratio"] == 0.5
    assert oracle == features(events, initial, point)
    assert "INTERVAL 60 SECONDS" in feature_sql(60)
    with pytest.raises(ValueError):
        feature_sql(10)
