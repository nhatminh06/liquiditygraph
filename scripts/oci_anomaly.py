"""Bounded replay of existing synthetic Flink features into Kafka anomaly decisions."""

import json
import time
import urllib.request
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from liquiditygraph.events import consumer_config, producer_config
from liquiditygraph.online import model_features


def run(bootstrap="liquiditygraph-kafka:9092", endpoint="http://127.0.0.1:8000"):
    identity = "anomaly-" + uuid.uuid4().hex[:12]
    topic = identity + "-decisions"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.create_topics(
        [NewTopic(topic, 1, 1)], request_timeout=10
    ).values():
        future.result(timeout=15)
    consumer = Consumer(consumer_config(bootstrap, identity))
    producer = Producer(producer_config(bootstrap))
    decisions = []
    errors = []
    try:
        low, high = consumer.get_watermark_offsets(
            TopicPartition("online-features", 0), timeout=10
        )
        assert 0 < high - low <= 1000
        consumer.assign([TopicPartition("online-features", 0, low)])
        deadline = time.monotonic() + 60
        while len(decisions) < high - low and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            feature = json.loads(message.value())
            request = urllib.request.Request(
                endpoint + "/v1/predict",
                data=json.dumps(
                    {"schema_version": 1, "features": model_features(feature)}
                ).encode(),
                headers={"Content-Type": "application/json"},
            )
            started = time.monotonic()
            with urllib.request.urlopen(request, timeout=5) as response:
                assert response.status == 200
                prediction = json.load(response)
            decision = {
                "feature_id": feature["feature_id"],
                "simulation_id": feature["simulation_id"],
                "source_offset": message.offset(),
                "probability": prediction["probability"],
                "anomaly": prediction["predicted_stress"],
                "model": prediction["model"],
                "version": prediction["version"],
                "latency_ms": (time.monotonic() - started) * 1000,
                "provenance": "synthetic",
                "execution": "historical Flink feature replay; not fresh Redis inference",
            }
            producer.produce(
                topic,
                key=feature["feature_id"],
                value=json.dumps(decision),
                on_delivery=lambda error, _: (
                    errors.append(str(error)) if error else None
                ),
            )
            producer.poll(0)
            decisions.append(decision)
        assert len(decisions) == high - low
        assert producer.flush(10) == 0 and not errors
        consumer.assign([TopicPartition(topic, 0, 0)])
        output = []
        deadline = time.monotonic() + 20
        while len(output) < len(decisions) and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is not None:
                if message.error():
                    raise RuntimeError(str(message.error()))
                output.append(json.loads(message.value()))
        assert output == decisions
        return {
            "identity": identity,
            "topic": topic,
            "source_offsets": [low, high],
            "decisions": output,
            "kafka_readback_parity": True,
        }
    finally:
        consumer.close()


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True))
