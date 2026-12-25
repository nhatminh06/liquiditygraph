"""Feature mapping and materializer failure boundaries; Lua is tested on real Redis."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from liquiditygraph import online
from liquiditygraph.features import features
from liquiditygraph.ml import SCHEMA


def snapshot(simulation="s"):
    row = features([], {"a": 1000}, datetime.now(UTC).replace(second=0, microsecond=0))[
        0
    ]
    point = datetime.fromisoformat(row["prediction_timestamp"])
    return {
        "schema_version": 1,
        "window_convention": "(t-window,t]",
        "simulation_id": simulation,
        "institution_id": "a",
        "prediction_timestamp": row["prediction_timestamp"],
        "feature_id": f"{simulation}:a:{int(point.timestamp() * 1000)}",
        "available_liquidity": row["available_liquidity"],
        "utilization": row["utilization"],
        "provenance": "synthetic",
        "windows": {w: row[w] for w in ("60", "300", "900", "3600")},
    }


def test_online_mapping_is_exact_and_does_not_accept_labels():
    data = snapshot()
    flat = online.model_features(data)
    assert list(flat) == SCHEMA
    assert flat["available_liquidity"] == 1000 and flat["3600.transaction_count"] == 0
    data["label"] = 1
    with pytest.raises(ValueError):
        online.model_features(data)
    data = snapshot()
    data["windows"]["60"].pop("volatility")
    with pytest.raises(ValueError):
        online.model_features(data)
    for age, retention in [(0, 1), (2, 1), (1, float("inf"))]:
        with pytest.raises(ValueError):
            online.FeatureStore(None, "s", max_age=age, retention=retention)


class Consumer:
    def __init__(self, values, fail=False):
        self.values = iter(values)
        self.commits = 0
        self.closed = False
        self.fail = fail

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        raw = next(self.values, None)
        return (
            None
            if raw is None
            else SimpleNamespace(
                value=lambda: raw,
                error=lambda: None,
                key=lambda: json.loads(raw).get("feature_id", "").encode(),
            )
        )

    def commit(self, **kwargs):
        if self.fail:
            raise RuntimeError("commit failed after write")
        self.commits += 1
        return [SimpleNamespace(error=None)]

    def close(self):
        self.closed = True


def test_commit_is_after_materialization_and_rejections_are_reported():
    raw = json.dumps(snapshot()).encode()
    written = []
    store = SimpleNamespace(put=lambda data: written.append(data) or "applied")
    c = Consumer([raw], fail=True)
    with pytest.raises(RuntimeError):
        online.materialize(c, "features", {"s": store}, limit=1)
    assert written == [raw] and c.commits == 0 and c.closed
    c = Consumer([b"{}", raw])
    result = online.materialize(c, "features", {"s": store}, limit=2)
    assert (
        result["invalid"] == 1
        and result["applied"] == 1
        and c.commits == 2
        and c.closed
    )
    c = Consumer([])
    result = online.materialize(c, "features", {"s": store}, limit=1, timeout=0.01)
    assert result["received"] == 0 and c.closed


def test_redis_failures_are_bounded_and_never_committed():
    import redis

    raw = json.dumps(snapshot()).encode()
    attempts = []

    def unavailable(data):
        attempts.append(1)
        raise redis.ConnectionError("unavailable")

    c = Consumer([raw])
    store = SimpleNamespace(put=unavailable)
    with pytest.raises(redis.ConnectionError):
        online.materialize(c, "features", {"s": store}, limit=1)
    assert len(attempts) == 3 and c.commits == 0 and c.closed


def test_secret_config_requires_private_permissions(tmp_path):
    config = tmp_path / "connection.json"
    config.write_text(
        json.dumps(
            {
                "connection": {
                    "host": "127.0.0.1",
                    "port": 1,
                    "username": "test",
                    "password": "not-a-real-credential",
                },
                "simulation_id": "s",
            }
        )
    )
    config.chmod(0o644)
    with pytest.raises(ValueError, match="private"):
        online.from_config(config)
    config.chmod(0o600)
    with pytest.raises(ValueError, match="simulation"):
        online.from_config(config, expected_simulation="other")
    store = online.from_config(config)
    store.close()


def test_secret_config_accepts_explicit_second_simulation(tmp_path):
    config = tmp_path / "connection.json"
    config.write_text(
        json.dumps(
            {
                "connection": {
                    "host": "127.0.0.1",
                    "port": 1,
                    "username": "test",
                    "password": "not-a-real-credential",
                },
                "simulation_id": "simulation-2",
            }
        )
    )
    config.chmod(0o600)
    store = online.from_config(config, expected_simulation="simulation-2")
    assert store.simulation_id == "simulation-2"
    store.close()


def test_simulation_namespaces_and_materializer_reject_cross_simulation_events():
    writes = []

    class Client:
        def register_script(self, _):
            return lambda **kwargs: writes.append(kwargs) or b"applied"

    first = online.FeatureStore(Client(), "r4trial")
    second = online.FeatureStore(Client(), "simulation-2")
    assert first.key("a") != second.key("a")
    assert second.put(json.dumps(snapshot("simulation-2")).encode()) == "applied"
    assert writes[0]["keys"][0].startswith("lg:online:v1:simulation-2:")
    assert json.loads(writes[0]["args"][2])["simulation_id"] == "simulation-2"
    with pytest.raises(ValueError, match="simulation"):
        first.put(json.dumps(snapshot("simulation-2")).encode())
    raw = json.dumps(snapshot("simulation-2")).encode()
    consumer = Consumer([raw])
    result = online.materialize(
        consumer,
        "features",
        {"r4trial": first},
        limit=1,
    )
    assert result["invalid"] == 1 and result["applied"] == 0
    assert consumer.commits == 1


@pytest.mark.parametrize("simulation", ["r4trial", "simulation-2"])
def test_materializer_restarts_bounded_batches_and_keeps_offsets_on_failure(
    simulation,
):
    raw = json.dumps(snapshot(simulation)).encode()
    store = SimpleNamespace(simulation_id=simulation, put=lambda _: "applied")
    consumers = [Consumer([raw]), Consumer([raw])]
    created = consumers.copy()
    stats = online.run_materializer(
        lambda: consumers.pop(0), "features", store, batches=2, seconds=0.01
    )
    assert stats["received"] == 2 and stats["applied"] == 2
    assert all(c.closed and c.commits == 1 for c in created)


def test_materializer_stops_after_bounded_transport_failures():
    class Broken(Consumer):
        def poll(self, timeout):
            raise RuntimeError("broker unavailable")

    attempts = []

    def factory():
        attempts.append(1)
        return Broken([])

    with pytest.raises(RuntimeError, match="broker unavailable"):
        online.run_materializer(
            factory,
            "features",
            SimpleNamespace(simulation_id="s"),
            batches=4,
            max_failures=3,
        )
    assert len(attempts) == 3


def test_materializer_retries_native_kafka_transport_exception():
    from confluent_kafka import KafkaError, KafkaException

    class Broken(Consumer):
        def poll(self, timeout):
            raise KafkaException(KafkaError(KafkaError._TRANSPORT, "unavailable"))

    attempts = []

    def factory():
        attempts.append(1)
        return Broken([])

    with pytest.raises(KafkaException):
        online.run_materializer(
            factory,
            "features",
            SimpleNamespace(simulation_id="s"),
            max_failures=2,
        )
    assert len(attempts) == 2
