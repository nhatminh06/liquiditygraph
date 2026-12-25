"""Versioned synthetic Kafka events and bounded at-least-once delivery."""

import hashlib
import json
import re
import sqlite3
from contextlib import closing
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from time import monotonic

from .finance import Transaction


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
        raise ValueError("invalid event identifier")


def _validate(data):
    fields = set(Transaction.__dataclass_fields__) | {"simulation_id"}
    if not isinstance(data, dict) or set(data) != fields:
        raise ValueError("invalid event fields")
    data = data.copy()
    simulation = data.pop("simulation_id")
    _identifier(simulation)
    for field in ("event_id", "sender", "receiver", "category", "scenario"):
        _identifier(data[field])
    if type(data["schema_version"]) is not int or type(data["amount"]) is not int:
        raise ValueError("integer schema version and cents required")
    if data["amount"] > 2**63 - 1 or data["outcome"] not in {
        "settled",
        "rejected_insufficient_liquidity",
    }:
        raise ValueError("invalid amount or unsettled event")
    data["timestamp"] = datetime.fromisoformat(data["timestamp"])
    return Transaction(**data), simulation


def encode(event, simulation_id):
    """Stable simulation/sender key; ordered only within an unchanged partition map."""
    if event.timestamp.tzinfo is None or event.timestamp.utcoffset() is None:
        raise ValueError("aware event timestamp required")
    data = asdict(event)
    data["timestamp"] = event.timestamp.astimezone(UTC).isoformat()
    data["simulation_id"] = simulation_id
    _validate(data)
    payload = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    return f"{simulation_id}:{event.sender}".encode(), payload


def decode(payload):
    """Reject ambiguous JSON, unknown fields and non-final financial events."""

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = value
        return result

    try:
        if not isinstance(payload, bytes) or len(payload) > 65536:
            raise ValueError("event exceeds 64 KiB")
        return _validate(json.loads(payload, object_pairs_hook=unique))
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
        raise ValueError("invalid financial event") from exc


def producer_config(bootstrap, timeout=30):
    return {
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "message.send.max.retries": 5,
        "delivery.timeout.ms": int(timeout * 1000),
        "request.timeout.ms": min(5000, int(timeout * 1000)),
        "queue.buffering.max.messages": 10000,
        "queue.buffering.max.kbytes": 32768,
        "allow.auto.create.topics": False,
    }


def consumer_config(bootstrap, group):
    return {
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False,
        "socket.timeout.ms": 5000,
        "session.timeout.ms": 6000,
    }


def publish(client, topic, transactions, simulation_id, timeout=30, limit=100000):
    """Await every delivery report; fail boundedly on queue pressure or delivery loss."""
    if type(limit) is not int or not 1 <= limit <= 100000 or timeout <= 0:
        raise ValueError("positive bounded event limit and timeout required")
    deadline = monotonic() + timeout
    delivered, errors = [], []

    def acknowledged(error, message):
        if error:
            errors.append(str(error))
        else:
            delivered.append((message.partition(), message.offset()))

    count = 0
    try:
        for event in transactions:
            if count >= limit:
                raise ValueError("publication event limit exceeded")
            key, payload = encode(event, simulation_id)
            while True:
                if monotonic() >= deadline:
                    raise TimeoutError("producer queue/delivery deadline")
                try:
                    client.produce(
                        topic, key=key, value=payload, on_delivery=acknowledged
                    )
                    break
                except BufferError:
                    client.poll(min(0.05, max(0, deadline - monotonic())))
            count += 1
            client.poll(0)
    finally:
        remaining = client.flush(max(0, deadline - monotonic()))
    if errors or remaining or len(delivered) != count:
        raise RuntimeError(f"delivery failed: {errors}; pending={remaining}")
    return delivered


def publish_synthetic(client, topic, *, simulation_id, seed, count, start):
    """Keep event IDs and bytes stable across bounded Job retries."""
    from .generator import Config, generate

    _identifier(simulation_id)
    if type(count) is not int or not 1 <= count <= 10000:
        raise ValueError("bounded synthetic trial required")
    config = Config(5, count, seed, "pressure", start, 0.001, 1000, 100)
    transactions = list(generate(config))
    balances = {f"institution-{i:03d}": 1000 for i in range(5)}
    for event in transactions:
        if event.outcome == "settled":
            balances[event.sender] -= event.amount
            balances[event.receiver] += event.amount
    sender = max(balances, key=balances.get)
    receiver = next(bank for bank in balances if bank != sender)
    advance = replace(
        transactions[-1],
        sender=sender,
        receiver=receiver,
        outcome="settled",
        event_id="watermark",
        amount=1,
        timestamp=start + timedelta(seconds=64),
    )
    return publish(
        client, topic, [*transactions, advance], simulation_id, limit=count + 1
    )


def consume(client, topic, ledger, process, limit=10000, timeout=60):
    """Persist receipts before offset+1 commit. Poison messages stop without commit.

    A crash between process() and the receipt commit may repeat external effects;
    processing must be idempotent. Receipts survive consumer/group replay.
    """
    result = {"received": 0, "processed": 0, "duplicates": 0}
    if type(limit) is not int or not 1 <= limit <= 100000 or timeout <= 0:
        raise ValueError("positive bounded event limit and timeout required")
    deadline = monotonic() + timeout
    try:
        with closing(sqlite3.connect(ledger)) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS receipts (simulation TEXT, event TEXT, digest TEXT NOT NULL, PRIMARY KEY(simulation,event))"
            )
            client.subscribe([topic])
            while result["received"] < limit:
                if monotonic() >= deadline:
                    raise TimeoutError("consumer deadline before requested event count")
                message = client.poll(min(0.2, max(0, deadline - monotonic())))
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                event, simulation = decode(message.value())
                key, canonical = encode(event, simulation)
                if message.key() != key:
                    raise ValueError("partition key mismatch")
                digest = hashlib.sha256(canonical).hexdigest()
                old = db.execute(
                    "SELECT digest FROM receipts WHERE simulation=? AND event=?",
                    (simulation, event.event_id),
                ).fetchone()
                if old and old[0] != digest:
                    raise ValueError("conflicting event identity")
                if old:
                    result["duplicates"] += 1
                else:
                    process(event, simulation)
                    db.execute(
                        "INSERT INTO receipts VALUES (?,?,?)",
                        (simulation, event.event_id, digest),
                    )
                    db.commit()
                    result["processed"] += 1
                commits = client.commit(message=message, asynchronous=False)
                if any(partition.error for partition in commits):
                    raise RuntimeError("offset commit failed")
                result["received"] += 1
    finally:
        client.close()
    return result
