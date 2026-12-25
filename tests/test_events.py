"""Event boundaries and delivery failures; transport fakes are not broker evidence."""

import json
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from liquiditygraph import events
from liquiditygraph.finance import Transaction

EVENT = Transaction(
    "e1",
    1,
    datetime(2026, 1, 1, tzinfo=UTC),
    "a",
    "b",
    21,
    "USD",
    "payment",
    "settled",
    "normal",
)


def test_contract_round_trip_and_strict_validation():
    key, payload = events.encode(EVENT, "simulation-1")
    assert key == b"simulation-1:a"
    assert events.decode(payload) == (EVENT, "simulation-1")
    assert events.encode(EVENT, "simulation-1")[1] == payload
    for field, value in [
        ("amount", 2.5),
        ("amount", True),
        ("schema_version", True),
        ("sender", 42),
        ("outcome", "pending"),
        ("timestamp", "2026-01-01"),
        ("simulation_id", ""),
    ]:
        data = json.loads(payload)
        data[field] = value
        with pytest.raises(ValueError):
            events.decode(json.dumps(data).encode())
    for raw in [b"null", b'{"amount":1,"amount":2}', b"x" * 65537, b"{}", b"\xff"]:
        with pytest.raises(ValueError):
            events.decode(raw)


class Producer:
    def __init__(self, error=None, blocked=False):
        self.error, self.blocked, self.sent, self.flushed = error, blocked, [], False

    def produce(self, topic, **kwargs):
        if self.blocked:
            raise BufferError("full")
        self.sent.append((topic, kwargs))
        kwargs["on_delivery"](
            self.error,
            SimpleNamespace(partition=lambda: 0, offset=lambda: len(self.sent) - 1),
        )

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        self.flushed = True
        return 0


def test_publish_reports_delivery_and_backpressure():
    p = Producer()
    assert events.publish(p, "transactions", [EVENT], "s") == [(0, 0)]
    assert p.flushed and p.sent[0][1]["key"] == b"s:a"
    p = Producer(error="unavailable")
    with pytest.raises(RuntimeError):
        events.publish(p, "transactions", [EVENT], "s")
    p = Producer(blocked=True)
    with pytest.raises(TimeoutError):
        events.publish(p, "transactions", [EVENT], "s", timeout=0.01)
    assert p.flushed
    with pytest.raises(ValueError):
        events.publish(p, "transactions", [replace(EVENT, amount=1.5)], "s")


def test_bounded_synthetic_retries_preserve_logical_identity():
    first, retry = Producer(), Producer()
    kwargs = {
        "simulation_id": "trial",
        "seed": 42,
        "count": 10,
        "start": datetime(2026, 1, 1, tzinfo=UTC),
    }
    assert len(events.publish_synthetic(first, "transactions", **kwargs)) == 11
    assert len(events.publish_synthetic(retry, "transactions", **kwargs)) == 11
    assert [(x[1]["key"], x[1]["value"]) for x in first.sent] == [
        (x[1]["key"], x[1]["value"]) for x in retry.sent
    ]
    assert events.decode(first.sent[-1][1]["value"])[0].event_id == "watermark"
    with pytest.raises(ValueError):
        events.publish_synthetic(Producer(), "transactions", **{**kwargs, "count": 0})


class Message:
    def __init__(self, payload, key=b"s:a", error=None):
        self.payload, self.k, self.err = payload, key, error

    def value(self):
        return self.payload

    def key(self):
        return self.k

    def error(self):
        return self.err


class Consumer:
    def __init__(self, messages, commit_error=False):
        self.messages, self.commits, self.closed = iter(messages), 0, False
        self.commit_error = commit_error

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        return next(self.messages, None)

    def commit(self, **kwargs):
        self.commits += 1
        return [SimpleNamespace(error="commit failed" if self.commit_error else None)]

    def close(self):
        self.closed = True


def test_receipts_survive_restart_and_conflicts_stop_before_processing(tmp_path):
    _, raw = events.encode(EVENT, "s")
    ledger = tmp_path / "receipts.db"
    seen = []
    c = Consumer([Message(raw), Message(raw)])
    result = events.consume(
        c, "transactions", ledger, lambda e, s: seen.append(e), limit=2
    )
    assert result == {"received": 2, "processed": 1, "duplicates": 1}
    assert c.commits == 2 and c.closed and seen == [EVENT]
    c = Consumer([Message(raw)])
    assert (
        events.consume(
            c,
            "transactions",
            ledger,
            lambda *args: pytest.fail("duplicate fitted"),
            limit=1,
        )["duplicates"]
        == 1
    )
    _, changed = events.encode(replace(EVENT, amount=22), "s")
    c = Consumer([Message(changed)])
    with pytest.raises(ValueError, match="conflict"):
        events.consume(
            c,
            "transactions",
            ledger,
            lambda *args: pytest.fail("conflict processed"),
            limit=1,
        )
    assert c.commits == 0 and c.closed


def test_consumer_failure_never_advances_offsets(tmp_path):
    _, raw = events.encode(EVENT, "s")
    for message in [
        Message(b"{}"),
        Message(raw, key=b"wrong"),
        Message(raw, error="transport"),
    ]:
        c = Consumer([message])
        with pytest.raises((ValueError, RuntimeError)):
            events.consume(
                c,
                "transactions",
                tmp_path / "r.db",
                lambda *args: pytest.fail("bad processed"),
                limit=1,
            )
        assert c.commits == 0 and c.closed
    c = Consumer([Message(raw)])

    def fail(*args):
        raise RuntimeError("processor failed")

    with pytest.raises(RuntimeError):
        events.consume(c, "transactions", tmp_path / "r.db", fail, limit=1)
    assert c.commits == 0 and c.closed
    c = Consumer([Message(raw)], commit_error=True)
    with pytest.raises(RuntimeError, match="commit"):
        events.consume(
            c, "transactions", tmp_path / "r.db", lambda *args: None, limit=1
        )
    assert c.closed
    c = Consumer([])
    with pytest.raises(TimeoutError):
        events.consume(
            c,
            "transactions",
            tmp_path / "r.db",
            lambda *args: None,
            limit=1,
            timeout=0.01,
        )
    assert c.closed


def test_encode_rejects_naive_time_and_shutdown_reports_pending():
    with pytest.raises(ValueError):
        events.encode(replace(EVENT, timestamp=datetime(2026, 1, 1)), "s")
    p = Producer()
    p.flush = lambda timeout: 1
    with pytest.raises(RuntimeError):
        events.publish(p, "transactions", [EVENT], "s")
    for kwargs in [{"limit": 0}, {"timeout": 0}]:
        with pytest.raises(ValueError):
            events.publish(p, "transactions", [EVENT], "s", **kwargs)


def test_synthetic_producer_matches_flink_settlement_contract():
    producer = Producer()
    events.publish_synthetic(
        producer,
        "transactions",
        simulation_id="trial",
        seed=42,
        count=1000,
        start=datetime(2026, 1, 1, tzinfo=UTC),
    )
    balances = {f"institution-{i:03d}": 1000 for i in range(5)}
    for _, message in producer.sent:
        event, _ = events.decode(message["value"])
        accepted = balances[event.sender] >= event.amount
        assert accepted == (event.outcome == "settled")
        if accepted:
            balances[event.sender] -= event.amount
            balances[event.receiver] += event.amount
    assert sum(balances.values()) == 5000
