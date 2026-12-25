"""Opt-in real broker lifecycle; requires the fresh, complete Kafka image scan.

Run LG_KAFKA_RUNTIME=1 uv run --locked pytest tests/test_kafka_runtime.py -s.
Creates and removes only its own uniquely named container and volume.
"""

import hashlib
import json
import os
import shutil
import socket
import subprocess
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from liquiditygraph.events import (
    consume,
    consumer_config,
    producer_config,
    publish,
)
from liquiditygraph.generator import Config, generate

IMAGE = "sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb"
pytestmark = pytest.mark.skipif(
    os.getenv("LG_KAFKA_RUNTIME") != "1",
    reason="explicit security-gated broker qualification only",
)


def docker(*args):
    return subprocess.check_output(
        ["docker", *args], text=True, stderr=subprocess.STDOUT, timeout=60
    ).strip()


class ObservedConsumer:
    """Record actual transport offsets to verify per-partition order and lag."""

    def __init__(self, bootstrap, group):
        self.client = Consumer(consumer_config(bootstrap, group))
        self.offsets = {}
        self.key_partitions = {}

    def subscribe(self, topics):
        self.client.subscribe(topics)

    def poll(self, timeout):
        message = self.client.poll(timeout)
        if message is not None and not message.error():
            partition, offset = message.partition(), message.offset()
            assert offset > self.offsets.get(partition, -1)
            self.offsets[partition] = offset
            assert self.key_partitions.setdefault(message.key(), partition) == partition
        return message

    def commit(self, **kwargs):
        return self.client.commit(**kwargs)

    def close(self):
        self.client.close()


def test_real_kafka_lifecycle(tmp_path):
    scan = json.loads(Path(".build/m30-kafka-scan.json").read_text())
    assert scan["Metadata"]["ImageID"] == IMAGE
    assert scan["Metadata"]["OS"]["Family"] == "alpine"
    assert {r["Class"] for r in scan["Results"]} >= {"os-pkgs", "lang-pkgs"}
    assert any(r.get("Type") == "jar" for r in scan["Results"])
    assert all(not r.get("Vulnerabilities") for r in scan["Results"])
    assert (
        datetime.now(UTC) - datetime.fromisoformat(scan["CreatedAt"])
    ).total_seconds() < 86400
    for database in ["db", "java-db"]:
        metadata = json.loads(
            Path(f".build/trivy/{database}/metadata.json").read_text()
        )
        assert datetime.now(UTC) < datetime.fromisoformat(metadata["NextUpdate"])
    assert shutil.disk_usage(".").free > 25 * 1024**3
    inspected = json.loads(docker("image", "inspect", IMAGE))[0]
    assert inspected["Id"] == IMAGE and inspected["Architecture"] == "amd64"
    assert Path(".build/m30-kafka-sbom.json").is_file()
    name = "liquiditygraph-m30-" + uuid.uuid4().hex[:10]
    volume = name + "-data"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    bootstrap = f"127.0.0.1:{port}"
    topic = "liquiditygraph.transactions.v1"
    report = {"image": IMAGE, "workloads": [], "errors": 0}
    stop = threading.Event()
    peaks = []

    def sample():
        while not stop.is_set():
            try:
                info = json.loads(
                    docker("stats", "--no-stream", "--format", "{{json .}}", name)
                )
                peaks.append(info["MemUsage"].split(" / ")[0])
            except subprocess.SubprocessError, ValueError, KeyError:
                pass
            stop.wait(0.5)

    def ready():
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                metadata = AdminClient({"bootstrap.servers": bootstrap}).list_topics(
                    timeout=2
                )
                if metadata.brokers:
                    return
            except KafkaException as exc:
                report["last_readiness_error"] = str(exc)
            time.sleep(0.2)
        raise TimeoutError("broker readiness")

    docker("volume", "create", "--label", "project=liquiditygraph", volume)
    monitor = threading.Thread(target=sample, daemon=True)
    started = time.perf_counter()
    try:
        args = [
            "run",
            "-d",
            "--name",
            name,
            "--label",
            "project=liquiditygraph",
            "--memory",
            "2g",
            "--cpus",
            "1",
            "--pids-limit",
            "256",
            "-p",
            f"127.0.0.1:{port}:9092",
            "-v",
            f"{volume}:/var/lib/kafka/data",
        ]
        environment = {
            "KAFKA_NODE_ID": "1",
            "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
            "CLUSTER_ID": "LGm30_qualification001A",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "3",
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
            "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_LOG_SEGMENT_BYTES": "1048576",
            "KAFKA_LOG_PREALLOCATE": "false",
            "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
        }
        for key, value in environment.items():
            args += ["-e", f"{key}={value}"]
        docker(*args, IMAGE)
        monitor.start()
        ready()
        report["startup_seconds"] = time.perf_counter() - started
        report["java"] = docker("exec", name, "java", "-version")
        report["kafka"] = docker(
            "exec", name, "/opt/kafka/bin/kafka-topics.sh", "--version"
        )
        admin = AdminClient({"bootstrap.servers": bootstrap})
        admin.create_topics(
            [NewTopic(topic, num_partitions=3, replication_factor=1)],
            request_timeout=15,
        )[topic].result(20)
        all_expected = {}
        total = 0
        for count in [1000, 10000]:
            simulation = f"simulation-{count}"
            transactions = list(
                generate(
                    Config(
                        5,
                        count,
                        42,
                        "pressure",
                        datetime(2026, 1, 1, tzinfo=UTC),
                        1,
                        1000,
                        100,
                    )
                )
            )
            expected = {event.event_id: event for event in transactions}
            all_expected[simulation] = expected
            submitted, latency, last_sender = {}, [], {}

            def timed(transactions=transactions, submitted=submitted):
                for event in transactions:
                    submitted[event.event_id] = time.perf_counter()
                    yield event

            producer = Producer(producer_config(bootstrap))
            begin = time.perf_counter()
            acknowledgements = publish(producer, topic, timed(), simulation)
            produced = time.perf_counter() - begin
            assert len(acknowledgements) == count

            def check(
                event,
                identity,
                simulation=simulation,
                expected=expected,
                latency=latency,
                submitted=submitted,
                last_sender=last_sender,
            ):
                assert identity == simulation and event == expected[event.event_id]
                index = int(event.event_id.removeprefix("event-"))
                assert index > last_sender.get(event.sender, -1)
                last_sender[event.sender] = index
                latency.append(time.perf_counter() - submitted[event.event_id])

            observer = ObservedConsumer(bootstrap, name)
            begin = time.perf_counter()
            outcome = consume(
                observer,
                topic,
                tmp_path / "receipts.db",
                check,
                limit=count,
                timeout=120,
            )
            consumed = time.perf_counter() - begin
            assert outcome == {"received": count, "processed": count, "duplicates": 0}
            assert len(observer.offsets) >= 2
            # Fresh group member sees committed offsets at the broker's high watermarks.
            inspector = Consumer(consumer_config(bootstrap, name))
            try:
                from confluent_kafka import TopicPartition

                partitions = [TopicPartition(topic, n) for n in range(3)]
                committed = inspector.committed(partitions, timeout=10)
                lag = sum(
                    inspector.get_watermark_offsets(p, timeout=10)[1] - p.offset
                    for p in committed
                )
                assert lag == 0
            finally:
                inspector.close()
            latency.sort()
            report["workloads"].append(
                {
                    "events": count,
                    "producer_seconds": produced,
                    "producer_events_per_second": count / produced,
                    "consumer_seconds": consumed,
                    "consumer_events_per_second": count / consumed,
                    "publication_to_processing_p50_seconds": latency[len(latency) // 2],
                    "publication_to_processing_p95_seconds": latency[
                        int(len(latency) * 0.95)
                    ],
                    "lag": lag,
                }
            )
            total += count
        # Consumer restart with the same group sees only the newly appended duplicate.
        publish(
            Producer(producer_config(bootstrap)), topic, [transactions[0]], simulation
        )
        result = consume(
            Consumer(consumer_config(bootstrap, name)),
            topic,
            tmp_path / "receipts.db",
            lambda *args: pytest.fail("duplicate reprocessed"),
            limit=1,
        )
        assert result["duplicates"] == 1
        # Invalid publication fails before reaching the broker; poison input injected explicitly.
        from dataclasses import replace

        with pytest.raises(ValueError):
            publish(
                Producer(producer_config(bootstrap)),
                topic,
                [replace(transactions[0], amount=1.5)],
                simulation,
            )
        poison_topic = "liquiditygraph.invalid.v1"
        admin = AdminClient({"bootstrap.servers": bootstrap})
        admin.create_topics(
            [NewTopic(poison_topic, num_partitions=1, replication_factor=1)]
        )[poison_topic].result(20)
        producer = Producer(producer_config(bootstrap))
        producer.produce(poison_topic, key=b"bad", value=b"{}")
        assert producer.flush(10) == 0
        for _ in range(2):
            with pytest.raises(ValueError):
                consume(
                    Consumer(consumer_config(bootstrap, name + "-invalid")),
                    poison_topic,
                    tmp_path / "invalid.db",
                    lambda *args: pytest.fail("malformed processed"),
                    limit=1,
                )
        # Connection failure and recovery using the same producer; no accepted loss hidden.
        retrying = Producer(producer_config(bootstrap, timeout=3))
        docker("stop", "-t", "15", name)
        with pytest.raises(RuntimeError):
            publish(retrying, topic, [transactions[0]], simulation, timeout=5)
        report["expected_delivery_failures"] = 1
        restart = time.perf_counter()
        docker("start", name)
        ready()
        report["restart_seconds"] = time.perf_counter() - restart
        assert (
            len(publish(retrying, topic, [transactions[0]], simulation, timeout=10))
            == 1
        )
        # New group after broker restart replays every persisted record and deduplicates.
        verified = set()

        def replay(event, identity):
            assert event == all_expected[identity][event.event_id]
            verified.add((identity, event.event_id))

        result = consume(
            Consumer(consumer_config(bootstrap, name + "-replay")),
            topic,
            tmp_path / "replay.db",
            replay,
            limit=total + 2,
            timeout=120,
        )
        assert len(verified) == total and result["duplicates"] == 2
        report["replay"] = result
        # Original group offsets and receipt ledger also survive the broker restart.
        result = consume(
            Consumer(consumer_config(bootstrap, name)),
            topic,
            tmp_path / "receipts.db",
            lambda *args: pytest.fail("restart duplicate processed"),
            limit=1,
        )
        assert result["duplicates"] == 1
        report["persistent_replay"] = result
        report["storage_allocated"] = docker(
            "exec", name, "du", "-sk", "/var/lib/kafka/data"
        )
        report["security_scan_sha256"] = hashlib.sha256(
            Path(".build/m30-kafka-scan.json").read_bytes()
        ).hexdigest()
        report["controlled_malformed_rejections"] = 2
        report["invalid_publication_rejections"] = 1
        report["status"] = "PASS"
    finally:
        stop.set()
        if monitor.ident:
            monitor.join(timeout=5)
        report["sampled_memory"] = peaks
        try:
            Path(".build/m30-kafka-broker.log").write_text(docker("logs", name))
        finally:
            docker("rm", "-f", name)
            docker("volume", "rm", volume)
            Path(".build/m30-runtime.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
