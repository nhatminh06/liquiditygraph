"""In-Pod, bounded data probe; writes only uniquely named acceptance fixtures."""

import hashlib
import json
import sys
import time
from datetime import UTC, datetime


def record_digest(records):
    digest = hashlib.sha256()
    previous = None
    for offset, key, value in records:
        if previous is not None and offset != previous + 1:
            raise ValueError("noncontiguous Kafka records")
        previous = offset
        for part in (str(offset).encode(), key or b"", value):
            digest.update(len(part).to_bytes(8, "big"))
            digest.update(part)
    return digest.hexdigest()


def main(mode, identity):
    from confluent_kafka import Consumer, TopicPartition

    from liquiditygraph.events import consumer_config
    from liquiditygraph.online import FeatureStore, _json, from_config

    store = from_config("/run/liquiditygraph/client.json")
    fixture = FeatureStore(
        store.client, store.simulation_id, max_age=600, retention=900
    )
    client = Consumer(consumer_config("liquiditygraph-kafka:9092", identity))
    topics = {}
    feature = None
    try:
        for topic in ("online-transactions", "online-features"):
            low, high = client.get_watermark_offsets(
                TopicPartition(topic, 0), timeout=5
            )
            assert 0 <= high - low <= 10000
            client.assign([TopicPartition(topic, 0, low)])
            records = []
            total_bytes = 0
            deadline = time.monotonic() + 30
            while len(records) < high - low and time.monotonic() < deadline:
                message = client.poll(0.2)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                total_bytes += len(message.value()) + len(message.key() or b"")
                assert total_bytes <= 16 * 1024**2, "bounded Kafka byte budget"
                records.append((message.offset(), message.key(), message.value()))
            assert len(records) == high - low, "bounded Kafka read incomplete"
            topics[topic] = {
                "low": low,
                "high": high,
                "count": len(records),
                "sha256": record_digest(records),
            }
            if topic == "online-features":
                assert records, "a durable feature template is required"
                feature = json.loads(records[0][2])
        offset = min(37, topics["online-transactions"]["high"] - 1)
        assert offset > 0
        if mode == "seed":
            client.commit(
                offsets=[TopicPartition("online-transactions", 0, offset)],
                asynchronous=False,
            )
        else:
            committed = client.committed(
                [TopicPartition("online-transactions", 0)], timeout=5
            )[0].offset
            assert committed == offset, (committed, offset)
            client.assign([TopicPartition("online-transactions", 0, committed)])
            message = client.poll(5)
            assert (
                message is not None
                and not message.error()
                and message.offset() == offset
            )
    finally:
        client.close()
    result = {"topics": topics, "consumer_offset": offset}
    result["processor_offsets"] = {}
    for group, topic in (
        ("liquiditygraph-flink-m31", "online-transactions"),
        ("liquiditygraph-materializer", "online-features"),
    ):
        observer = Consumer(consumer_config("liquiditygraph-kafka:9092", group))
        try:
            committed = observer.committed([TopicPartition(topic, 0)], timeout=5)[
                0
            ].offset
            result["processor_offsets"][group] = committed
            assert committed == topics[topic]["high"], "existing processor has lag"
        finally:
            observer.close()
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    for username in (None, "default"):
        denied = redis.Redis(
            host="liquiditygraph-redis",
            port=6379,
            username=username,
            password="disabled-test" if username else None,
            socket_timeout=0.5,
            socket_connect_timeout=0.5,
            retry=Retry(NoBackoff(), 0),
        )
        try:
            denied.ping()
        except redis.exceptions.AuthenticationError:
            pass
        else:
            raise AssertionError("unauthenticated/default access unexpectedly allowed")
        finally:
            denied.close()
    result["unauthenticated_and_default_access_denied"] = True
    names = {kind: f"{identity}-{kind}" for kind in ("good", "bad")}
    if mode == "seed":
        point = datetime.now(UTC).replace(microsecond=0)
        for kind, institution in names.items():
            row = dict(feature)
            row.update(
                institution_id=institution,
                simulation_id=store.simulation_id,
                prediction_timestamp=point.isoformat(),
                feature_id=f"{store.simulation_id}:{institution}:{int(point.timestamp() * 1000)}",
            )
            assert fixture.put(_json(row).encode()) == "applied"
            if kind == "bad":
                store.client.hset(fixture.key(institution), "digest", "0" * 64)
    good = names["good"]
    snapshot = fixture.get(good)
    raw = {
        k.decode(): v.decode()
        for k, v in store.client.hgetall(fixture.key(good)).items()
    }
    result.update(
        raw_snapshot_sha256=hashlib.sha256(_json(raw).encode()).hexdigest(),
        feature_id=snapshot["feature_id"],
        vector=snapshot["features"],
        ttl_ms=store.client.pttl(fixture.key(good)),
    )
    assert result["ttl_ms"] > 0
    failure_started = time.monotonic()
    try:
        fixture.get(names["bad"])
    except ValueError as exc:
        assert str(exc) == "features_invalid"
    else:
        raise AssertionError("corrupt recovery fixture was accepted")
    result["corrupt_snapshot_rejected"] = True
    import urllib.error
    import urllib.request

    def infer(institution):
        request = urllib.request.Request(
            "http://liquiditygraph-inference:8000/v1/predict/institution",
            data=json.dumps(
                {"schema_version": 1, "institution_id": institution}
            ).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as exc:
            return exc.code, json.load(exc)

    status, prediction = infer(good)
    assert status == 200 and prediction["feature_id"] == result["feature_id"]
    assert infer(names["bad"])[0] == 422
    result["failure_probe_seconds"] = time.monotonic() - failure_started
    assert result["failure_probe_seconds"] < 15
    result["prediction"] = prediction["probability"]
    if mode == "recover":
        badkey = fixture.key(names["bad"])
        canonical = _json(json.loads(store.client.hget(badkey, "snapshot")))
        store.client.hset(
            badkey, "digest", hashlib.sha256(canonical.encode()).hexdigest()
        )
        assert infer(names["bad"])[0] == 200
        result["corrupt_fixture_repaired"] = True
    persistence = store.client.info("persistence")
    assert (
        persistence["aof_enabled"] == 1 and persistence["aof_last_write_status"] == "ok"
    )
    result["redis_persistence"] = {
        k: persistence[k]
        for k in ("aof_enabled", "aof_current_size", "aof_last_write_status")
    }
    print(json.dumps(result))


if __name__ == "__main__":
    main(*sys.argv[1:])
