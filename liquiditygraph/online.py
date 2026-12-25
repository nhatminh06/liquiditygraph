"""Atomic, bounded online snapshots; at-least-once Kafka materialization."""

import argparse
import hashlib
import json
import logging
import math
import re
import time
from datetime import UTC, datetime
from pathlib import Path

import redis
from confluent_kafka import KafkaException
from redis.backoff import NoBackoff
from redis.retry import Retry

from .ml import SCHEMA
from .streaming import decode_feature

LOG = logging.getLogger(__name__)
UPDATE = """
local now = redis.call('TIME')
local wall = tonumber(now[1])*1000 + math.floor(tonumber(now[2])/1000)
local point = tonumber(ARGV[1])
if wall-point > tonumber(ARGV[7]) then return 'stale' end
if point-wall > tonumber(ARGV[8]) then return 'future' end
local receipt = redis.call('GET',KEYS[2])
if receipt then
  if receipt == ARGV[2] then return 'duplicate' else return 'conflict' end
end
local old = redis.call('HGET',KEYS[1],'timestamp_ms')
if old then
  if tonumber(old) > point then return 'older' end
  if tonumber(old) == point then
    if redis.call('HGET',KEYS[1],'digest') == ARGV[2] then return 'duplicate' else return 'conflict' end
  end
end
redis.call('HSET',KEYS[1],'timestamp_ms',ARGV[1],'digest',ARGV[2],
 'snapshot',ARGV[3],'vector',ARGV[4],'feature_names',ARGV[5],
 'materialized_ms',tostring(wall),'expires_ms',tostring(wall+tonumber(ARGV[6])))
redis.call('PEXPIRE',KEYS[1],ARGV[6])
redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[6])
return 'applied'
"""


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
        raise ValueError("invalid online identity")


def model_features(snapshot):
    """Map the existing nested stream contract into the immutable model ordering."""
    from .api import preprocess

    row = decode_feature(json.dumps(snapshot, allow_nan=False).encode())
    if set(row) != {
        "schema_version",
        "window_convention",
        "simulation_id",
        "institution_id",
        "prediction_timestamp",
        "feature_id",
        "available_liquidity",
        "utilization",
        "provenance",
        "windows",
    }:
        raise ValueError("exact streaming schema required")
    _identifier(row["simulation_id"])
    _identifier(row["institution_id"])
    fields = {name.split(".", 1)[1] for name in SCHEMA if "." in name}
    if any(set(w) != fields for w in row["windows"].values()):
        raise ValueError("exact window schema required")
    result = {
        name: row[name]
        if "." not in name
        else row["windows"][name.split(".", 1)[0]][name.split(".", 1)[1]]
        for name in SCHEMA
    }
    preprocess(result)
    return result


def connect(host, port, username, password, max_connections=8, timeout=0.5):
    if (
        not username
        or not password
        or not 1 <= max_connections <= 32
        or not 0 < timeout <= 5
    ):
        raise ValueError("authenticated bounded Redis connection required")
    pool = redis.ConnectionPool(
        host=host,
        port=int(port),
        username=username,
        password=password,
        max_connections=max_connections,
        socket_connect_timeout=timeout,
        socket_timeout=timeout,
        retry=Retry(NoBackoff(), 0),
        protocol=2,
    )
    return redis.Redis(connection_pool=pool)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class FeatureStore:
    def __init__(self, client, simulation_id, max_age=300, retention=600, max_future=1):
        _identifier(simulation_id)
        if (
            not all(math.isfinite(x) for x in (max_age, retention, max_future))
            or not 0 < max_age <= retention <= 86400
            or not 0 <= max_future <= 60
        ):
            raise ValueError("bounded freshness/retention required")
        self.client, self.simulation_id = client, simulation_id
        self.max_age, self.retention, self.max_future = max_age, retention, max_future
        self.update = client.register_script(UPDATE) if client is not None else None

    def key(self, institution):
        _identifier(institution)
        return f"lg:online:v1:{self.simulation_id}:{institution}"

    def put(self, payload):
        if not isinstance(payload, bytes) or len(payload) > 65536:
            raise ValueError("bounded byte payload required")
        row = decode_feature(payload)
        values = model_features(row)
        if row["simulation_id"] != self.simulation_id:
            raise ValueError("unexpected simulation")
        point = datetime.fromisoformat(row["prediction_timestamp"])
        if point.microsecond % 1000:
            raise ValueError("millisecond feature timestamp required")
        canonical = _json(row)
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        key = self.key(row["institution_id"])
        receipt = (
            key + ":receipt:" + hashlib.sha256(row["feature_id"].encode()).hexdigest()
        )
        result = self.update(
            keys=[key, receipt],
            args=[
                int(point.timestamp() * 1000),
                digest,
                canonical,
                _json(list(values.values())),
                _json(SCHEMA),
                int(self.retention * 1000),
                int(self.max_age * 1000),
                int(self.max_future * 1000),
            ],
        )
        return result.decode()

    def get(self, institution, now=None):
        raw = self.client.hgetall(self.key(institution))
        if not raw:
            raise ValueError("features_missing")
        try:
            data = {k.decode(): v.decode() for k, v in raw.items()}
            row = decode_feature(data["snapshot"].encode())
            values = model_features(row)
            if (
                row["simulation_id"] != self.simulation_id
                or row["institution_id"] != institution
                or _json(list(values.values())) != data["vector"]
                or data["feature_names"] != _json(SCHEMA)
                or hashlib.sha256(_json(row).encode()).hexdigest() != data["digest"]
            ):
                raise ValueError("features_invalid")
            now = time.time() if now is None else now
            point = datetime.fromisoformat(row["prediction_timestamp"]).timestamp()
            if int(point * 1000) != int(data["timestamp_ms"]):
                raise ValueError("features_invalid")
            age = now - point
            if age > self.max_age or now * 1000 >= int(data["expires_ms"]):
                raise ValueError("features_stale")
            if age < -self.max_future:
                raise ValueError("features_future")
            return {
                "features": values,
                "feature_id": row["feature_id"],
                "simulation_id": self.simulation_id,
                "feature_timestamp": row["prediction_timestamp"],
                "materialized_timestamp": datetime.fromtimestamp(
                    int(data["materialized_ms"]) / 1000, UTC
                ).isoformat(),
                "feature_age_seconds": age,
                "expires_at": datetime.fromtimestamp(
                    int(data["expires_ms"]) / 1000, UTC
                ).isoformat(),
            }
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            code = (
                str(exc)
                if str(exc) in {"features_stale", "features_future"}
                else "features_invalid"
            )
            raise ValueError(code) from exc

    def close(self):
        self.client.close()
        self.client.connection_pool.disconnect()


def from_config(path, expected_simulation=None):
    path = Path(path)
    if path.stat().st_mode & 0o077:
        raise ValueError("private secret config required")
    config = json.loads(path.read_text())
    simulation_id = config.get("simulation_id") if isinstance(config, dict) else None
    if expected_simulation is not None:
        _identifier(expected_simulation)
        if simulation_id != expected_simulation:
            raise ValueError("simulation identity mismatch")
    client = connect(**config["connection"])
    return FeatureStore(client, simulation_id, **config.get("policy", {}))


def materialize(client, topic, stores, limit=10000, timeout=60, stop=None):
    if not 1 <= limit <= 100000 or not 0 < timeout <= 3600:
        raise ValueError("bounded consumer required")
    result = {
        k: 0
        for k in (
            "received",
            "applied",
            "duplicate",
            "older",
            "conflict",
            "stale",
            "future",
            "invalid",
        )
    }
    deadline = time.monotonic() + timeout
    try:
        client.subscribe([topic])
        while (
            result["received"] < limit
            and time.monotonic() < deadline
            and not (stop and stop.is_set())
        ):
            message = client.poll(min(0.2, max(0, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                raise RuntimeError("Kafka transport failure")
            try:
                row = decode_feature(message.value())
                if message.key() != row["feature_id"].encode():
                    raise ValueError("feature key mismatch")
                store = stores[row["simulation_id"]]
                for attempt in range(3):
                    try:
                        outcome = store.put(message.value())
                        break
                    except redis.RedisError:
                        if attempt == 2:
                            raise
                        time.sleep(0.05 * (attempt + 1))
            except ValueError, KeyError:
                outcome = "invalid"
            if outcome not in result or outcome == "received":
                raise RuntimeError("unknown materialization outcome")
            result[outcome] += 1
            if outcome not in {"applied", "duplicate"}:
                LOG.warning(
                    json.dumps({"event": "feature_rejected", "reason": outcome})
                )
            commits = client.commit(message=message, asynchronous=False)
            if any(p.error for p in commits):
                raise RuntimeError("feature offset commit failed")
            result["received"] += 1
    finally:
        client.close()
    return result


def run_materializer(
    consumer_factory,
    topic,
    store,
    *,
    batches=None,
    seconds=60,
    max_failures=3,
    stop=None,
    report=None,
):
    """Restart bounded consumer sessions without acknowledging failed writes."""
    if batches is not None and batches < 1 or not 1 <= max_failures <= 10:
        raise ValueError("bounded materializer required")
    totals = {
        key: 0
        for key in (
            "received",
            "applied",
            "duplicate",
            "older",
            "conflict",
            "stale",
            "future",
            "invalid",
        )
    }
    failures = 0
    completed = 0
    while (batches is None or completed < batches) and not (stop and stop.is_set()):
        try:
            result = materialize(
                consumer_factory(),
                topic,
                {store.simulation_id: store},
                timeout=seconds,
                stop=stop,
            )
        except (RuntimeError, redis.RedisError, KafkaException) as exc:
            failures += 1
            if report:
                report(None, failures)
            if failures >= max_failures:
                raise
            LOG.warning(
                json.dumps(
                    {
                        "event": "materializer_retry",
                        "failure": failures,
                        "reason": type(exc).__name__,
                    }
                )
            )
            time.sleep(min(0.1 * failures, 1))
            continue
        failures = 0
        completed += 1
        for key, value in result.items():
            totals[key] += value
        if report:
            report(result, 0)
    return totals


if __name__ == "__main__":
    from confluent_kafka import Consumer

    from .events import consumer_config

    parser = argparse.ArgumentParser()
    for name in ("config", "bootstrap", "topic", "group"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--limit", type=int, default=10000)
    parser.add_argument("--seconds", type=float, default=60)
    args = parser.parse_args()
    store = from_config(args.config)
    try:
        print(
            json.dumps(
                materialize(
                    Consumer(consumer_config(args.bootstrap, args.group)),
                    args.topic,
                    {store.simulation_id: store},
                    args.limit,
                    args.seconds,
                )
            )
        )
    finally:
        store.close()
