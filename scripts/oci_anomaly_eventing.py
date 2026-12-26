"""Deliver bounded existing synthetic Kafka decisions to the private Eventing channel."""

import argparse
import hashlib
import json
import time
import urllib.request
import uuid

from confluent_kafka import Consumer, TopicPartition

from liquiditygraph.events import consumer_config


def event_for(decision, topic, partition, offset):
    """Keep decision identity and values unchanged in a CloudEvents envelope."""
    for field in ("simulation_id", "feature_id", "model", "version", "anomaly"):
        if field not in decision:
            raise ValueError(f"decision missing {field}")
    if decision.get("provenance") != "synthetic":
        raise ValueError("only synthetic decisions are permitted")
    return {
        "specversion": "1.0",
        "id": f"{topic}:{partition}:{offset}",
        "source": "urn:liquiditygraph:anomaly-decisions",
        "type": "com.liquiditygraph.anomaly.decision.v1",
        "datacontenttype": "application/json",
        "data": decision,
    }


def run(topic, endpoint, count, bootstrap="liquiditygraph-kafka:9092"):
    if not 1 <= count <= 100:
        raise ValueError("count must be between 1 and 100")
    consumer = Consumer(consumer_config(bootstrap, "eventing-" + uuid.uuid4().hex))
    delivered = []
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + 30
        while len(delivered) < count and time.monotonic() < deadline:
            message = consumer.poll(0.25)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            decision = json.loads(message.value())
            event = event_for(decision, topic, message.partition(), message.offset())
            request = urllib.request.Request(
                endpoint,
                data=json.dumps(event, sort_keys=True).encode(),
                headers={"Content-Type": "application/cloudevents+json"},
                method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                if response.status not in (200, 202, 204):
                    raise RuntimeError(f"channel returned {response.status}")
            delivered.append(
                {
                    "event_id": event["id"],
                    "feature_id": decision["feature_id"],
                    "simulation_id": decision["simulation_id"],
                    "data_sha256": hashlib.sha256(
                        json.dumps(
                            decision, sort_keys=True, separators=(",", ":")
                        ).encode()
                    ).hexdigest(),
                }
            )
        if len(delivered) != count:
            raise RuntimeError("bounded decision read timed out")
        return {"accepted": delivered, "delivery_semantics": "best effort"}
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--count", type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.topic, args.endpoint, args.count), sort_keys=True))
