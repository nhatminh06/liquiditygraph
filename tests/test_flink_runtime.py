"""Opt-in Kafka/Flink parity and checkpoint recovery; never starts rejected images."""

import json
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.request
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_kafka_runtime import IMAGE as KAFKA_IMAGE
from test_kafka_runtime import docker as _docker

from liquiditygraph.batch import feature_oracle
from liquiditygraph.events import consumer_config, encode, producer_config, publish
from liquiditygraph.features import features
from liquiditygraph.finance import Transaction
from liquiditygraph.generator import Config, generate
from liquiditygraph.streaming import decode_feature

pytestmark = pytest.mark.skipif(
    os.getenv("LG_FLINK_RUNTIME") != "1",
    reason="explicit security-gated Flink qualification only",
)


def docker(*args):
    try:
        return _docker(*args)
    except subprocess.CalledProcessError as exc:
        print(exc.output)
        Path(".build/m31-command-error.txt").write_text(exc.output)
        raise


INITIAL = {f"institution-{i:03d}": 1000 for i in range(5)}
START = datetime(2026, 1, 1, tzinfo=UTC)


def gate(path, image=None):
    scan = json.loads(Path(path).read_text())
    assert {r["Class"] for r in scan["Results"]} >= {"os-pkgs", "lang-pkgs"}
    assert any(r.get("Type") == "jar" for r in scan["Results"])
    assert all(not r.get("Vulnerabilities") for r in scan["Results"])
    assert (
        datetime.now(UTC) - datetime.fromisoformat(scan["CreatedAt"])
    ).total_seconds() < 86400
    identity = scan["Metadata"]["ImageID"]
    if image:
        assert identity == image
    assert (
        json.loads(docker("image", "inspect", identity))[0]["Architecture"] == "amd64"
    )
    for database in ["db", "java-db"]:
        metadata = json.loads(
            Path(f".build/trivy/{database}/metadata.json").read_text()
        )
        assert datetime.now(UTC) < datetime.fromisoformat(metadata["NextUpdate"])
    return identity


def fixture():
    def event(identity, seconds, sender, receiver, amount, status="settled"):
        return Transaction(
            identity,
            1,
            START + timedelta(seconds=seconds),
            f"institution-{sender:03d}",
            f"institution-{receiver:03d}",
            amount,
            "USD",
            "payment",
            status,
            "normal",
        )

    return [
        event("a", 0, 0, 1, 30),
        event("b", 0.000001, 1, 0, 7),
        event("d", 60, 1, 0, 10),
        event("c", 59, 0, 1, 4),
        event("e", 60, 0, 1, 2000, "rejected_insufficient_liquidity"),
        event("f", 60, 0, 1, 20),
        event("g", 61, 0, 1, 3),
        event("h", 65, 0, 1, 1),
    ]


def assert_parity(records, events, simulation, point):
    ordered = sorted(events, key=lambda e: (e.timestamp, e.event_id))
    reference = features(ordered, INITIAL, point)
    oracle = feature_oracle(ordered, INITIAL, point)
    for expected, independent in zip(reference, oracle, strict=True):
        key = (
            f"{simulation}:{expected['institution_id']}:{int(point.timestamp() * 1000)}"
        )
        actual = records[key]
        assert (
            actual["available_liquidity"]
            == expected["available_liquidity"]
            == independent["available_liquidity"]
        )
        assert actual["utilization"] == pytest.approx(expected["utilization"])
        for seconds in ["60", "300", "900", "3600"]:
            for feature, value in expected[seconds].items():
                assert actual["windows"][seconds][feature] == pytest.approx(
                    value, rel=1e-12, abs=1e-10
                )
                assert actual["windows"][seconds][feature] == pytest.approx(
                    independent[seconds][feature], rel=1e-12, abs=1e-10
                )
    assert (
        sum(
            records[f"{simulation}:{bank}:{int(point.timestamp() * 1000)}"][
                "available_liquidity"
            ]
            for bank in INITIAL
        )
        == 5000
    )


def test_java_feature_reference(tmp_path):
    gate(os.getenv("LG_FLINK_SCAN", ".build/m31-final-scan.json"))
    path = tmp_path / "events.jsonl"
    events = fixture()
    path.write_bytes(b"\n".join(encode(e, "reference")[1] for e in events))
    for seconds in [0, 60, 300, 900, 3600, 3660]:
        point = START + timedelta(seconds=seconds)
        raw = subprocess.check_output(
            [
                "java",
                "-cp",
                os.getenv(
                    "LG_FLINK_CLASSPATH",
                    ".build/stream-classes:.build/flink-libs/*:.build/stream-image/deps/*",
                ),
                "io.liquiditygraph.FinancialJob",
                "reference",
                str(path),
                point.isoformat(),
            ],
            text=True,
        )
        records = {
            r["feature_id"]: r
            for line in raw.splitlines()
            if (r := decode_feature(line.encode()))
        }
        assert_parity(records, events, "reference", point)


def test_actual_flink_checkpoint_recovery(tmp_path):
    image = gate(os.getenv("LG_FLINK_SCAN", ".build/m31-final-scan.json"))
    gate(os.getenv("LG_KAFKA_SCAN", ".build/m30-kafka-scan.json"), KAFKA_IMAGE)
    assert shutil.disk_usage(".").free > 25 * 1024**3
    name = "liquiditygraph-m31-" + uuid.uuid4().hex[:8]
    network = name + "-net"
    broker = name + "-kafka"
    jm = name + "-jm"
    tm = name + "-tm"
    volume = name + "-data"
    state = Path(".build/m31-state", name).resolve()
    state.mkdir(parents=True)
    state.chmod(0o777)
    # Independent free localhost ports; no externally published Flink RPC/controller ports.
    import socket

    def port():
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    kafka_port, rest_port = port(), port()
    bootstrap = f"127.0.0.1:{kafka_port}"
    rest = f"http://127.0.0.1:{rest_port}"
    report = {"image": image, "workloads": [], "samples": []}
    sample_names = [broker, jm, tm]
    stop = threading.Event()
    records = {}
    duplicates = 0
    consumer = None
    monitor = None

    def api(path, method="GET"):
        with urllib.request.urlopen(
            urllib.request.Request(rest + path, method=method), timeout=5
        ) as response:
            return json.load(response)

    def until(function, timeout=90):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                result = function()
                if result:
                    return result
            except (OSError, ValueError, KeyError, KafkaException) as exc:
                last = exc
            time.sleep(0.2)
        raise TimeoutError(str(last))

    def metrics(job):
        result = {}
        for vertex in api(f"/jobs/{job}")["vertices"]:
            prefix = f"/jobs/{job}/vertices/{vertex['id']}/subtasks/0/metrics"
            names = [
                x["id"]
                for x in api(prefix)
                if x["id"].endswith(
                    (
                        "late_events",
                        "duplicate_events",
                        "conflicting_events",
                        "invalid_events",
                        "cleaned_events",
                        "compute_nanos",
                        "compute_points",
                        "compute_max_nanos",
                    )
                )
            ]
            if names:
                for item in api(prefix + "?get=" + ",".join(names)):
                    result[item["id"]] = item["value"]
        return result

    def sample():
        while not stop.is_set():
            try:
                rows = docker(
                    "stats", "--no-stream", "--format", "{{json .}}", *sample_names
                )
                report["samples"].append([json.loads(row) for row in rows.splitlines()])
            except subprocess.SubprocessError, ValueError:
                pass
            stop.wait(0.5)

    def collect(simulation, point, timeout=90):
        nonlocal duplicates
        required = {
            f"{simulation}:{bank}:{int(point.timestamp() * 1000)}" for bank in INITIAL
        }
        deadline = time.monotonic() + timeout
        while not required <= records.keys() and time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            assert not message.error(), str(message.error())
            row = decode_feature(message.value())
            key = row["feature_id"]
            assert message.key() == key.encode()
            if key in records:
                assert records[key] == row
                duplicates += 1
            records[key] = row
        assert required <= records.keys(), (
            f"missing features: {required - records.keys()}"
        )

    def submit(checkpoint=None):
        args = ["exec", jm, "/opt/flink/bin/flink", "run", "-d"]
        if checkpoint:
            args += ["-s", checkpoint]
        text = docker(
            *args,
            "-c",
            "io.liquiditygraph.FinancialJob",
            "/opt/flink/usrlib/cogniflow-streaming.jar",
            f"{broker}:19092",
            "transactions",
            "features",
            "hand,trial1000,trial10000",
        )
        return re.search(r"JobID ([0-9a-f]{32})", text).group(1)

    def checkpoint_after(job, submitted):
        def completed():
            latest = api(f"/jobs/{job}/checkpoints").get("latest", {}).get("completed")
            return (
                latest if latest and latest["trigger_timestamp"] >= submitted else None
            )

        return until(completed)

    created = []
    try:
        docker("network", "create", "--label", "project=liquiditygraph", network)
        docker("volume", "create", "--label", "project=liquiditygraph", volume)
        env = {
            "KAFKA_NODE_ID": "1",
            "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_LISTENERS": "INTERNAL://:19092,HOST://:9092,CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": f"INTERNAL://{broker}:19092,HOST://127.0.0.1:{kafka_port}",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "INTERNAL:PLAINTEXT,HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
            "CLUSTER_ID": "LGm31_qualification001A",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "3",
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
            "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_LOG_SEGMENT_BYTES": "1048576",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
            "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
        }
        args = [
            "run",
            "-d",
            "--name",
            broker,
            "--label",
            "project=liquiditygraph",
            "--network",
            network,
            "--memory",
            "1g",
            "--cpus",
            "1",
            "-p",
            f"127.0.0.1:{kafka_port}:9092",
            "-v",
            f"{volume}:/var/lib/kafka/data",
        ]
        for k, v in env.items():
            args += ["-e", f"{k}={v}"]
        started = time.perf_counter()
        docker(*args, KAFKA_IMAGE)
        created.append(broker)
        admin = AdminClient({"bootstrap.servers": bootstrap})
        until(lambda: admin.list_topics(timeout=2).brokers)
        report["broker_startup_seconds"] = time.perf_counter() - started
        for future in admin.create_topics(
            [
                NewTopic("transactions", num_partitions=1, replication_factor=1),
                NewTopic("features", num_partitions=1, replication_factor=1),
            ]
        ).values():
            future.result(20)
        config = f"jobmanager.rpc.address: {jm}\nrest.bind-address: 0.0.0.0\ntaskmanager.numberOfTaskSlots: 1\nparallelism.default: 1\njobmanager.memory.process.size: 768m\ntaskmanager.memory.process.size: 1536m\nstate.backend.type: hashmap\n"
        started = time.perf_counter()
        for container, role, memory in [
            (jm, "jobmanager", "1g"),
            (tm, "taskmanager", "2g"),
        ]:
            args = [
                "run",
                "-d",
                "--name",
                container,
                "--label",
                "project=liquiditygraph",
                "--network",
                network,
                "--memory",
                memory,
                "--cpus",
                "1",
                "-v",
                f"{state}:/state",
                "-e",
                f"FLINK_PROPERTIES={config}",
                "-e",
                "JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2 --add-opens=java.base/java.util=ALL-UNNAMED",
            ]
            if role == "jobmanager":
                args += ["-p", f"127.0.0.1:{rest_port}:8081"]
            docker(*args, image, role)
            created.append(container)
        until(lambda: api("/overview")["taskmanagers"] == 1)
        report["flink_startup_seconds"] = time.perf_counter() - started
        report["java"] = docker("exec", jm, "java", "-version")
        monitor = threading.Thread(target=sample, daemon=True)
        monitor.start()
        job = submit()
        report["original_job"] = job
        consumer = Consumer(consumer_config(bootstrap, name))
        consumer.subscribe(["features"])
        events = fixture()
        producer = Producer(producer_config(bootstrap))
        publish(
            producer,
            "transactions",
            events + [events[5], replace(events[5], amount=21)],
            "hand",
        )
        collect("hand", START + timedelta(seconds=60))
        assert_parity(records, events, "hand", START)
        assert_parity(records, events, "hand", START + timedelta(seconds=60))
        # Watermark passed minute 1: a new event at second 10 must be dropped.
        late = replace(
            events[0], event_id="late", timestamp=START + timedelta(seconds=10)
        )
        publish(producer, "transactions", [late], "hand")
        completed = checkpoint_after(job, int(time.time() * 1000))
        report["checkpoint"] = completed
        report["metrics_before_restart"] = until(
            lambda: (
                m
                if (m := metrics(job))
                and any(int(v) >= 1 for k, v in m.items() if k.endswith("late_events"))
                else None
            )
        )
        assert any(
            int(v) >= 1
            for k, v in report["metrics_before_restart"].items()
            if k.endswith("late_events")
        )
        assert any(
            int(v) >= 1
            for k, v in report["metrics_before_restart"].items()
            if k.endswith("duplicate_events")
        )
        assert any(
            int(v) >= 1
            for k, v in report["metrics_before_restart"].items()
            if k.endswith("conflicting_events")
        )
        docker("exec", jm, "/opt/flink/bin/flink", "cancel", job)
        # REST aggregates lag checkpoint finalization; use the retained on-disk metadata.
        until(lambda: api(f"/jobs/{job}")["state"] == "CANCELED")
        retained = max(
            (state / "checkpoints" / job).glob("chk-*/_metadata"),
            key=lambda p: int(p.parent.name.removeprefix("chk-")),
        )
        checkpoint_id = int(retained.parent.name.removeprefix("chk-"))
        completed = until(
            lambda: api(f"/jobs/{job}/checkpoints/details/{checkpoint_id}")
        )
        assert completed["status"] == "COMPLETED"
        report["checkpoint"] = completed
        completed["external_path"] = "file:///state/" + str(
            retained.parent.relative_to(state)
        )
        post = replace(
            events[2],
            event_id="post",
            timestamp=START + timedelta(seconds=66),
            amount=2,
        )
        advance = replace(
            events[0],
            event_id="advance",
            timestamp=START + timedelta(seconds=3705),
            amount=1,
        )
        publish(producer, "transactions", [post, advance], "hand")
        recovery = time.perf_counter()
        job = submit(completed["external_path"])
        report["restored_job"] = job
        collect("hand", START + timedelta(seconds=120))
        report["recovery_seconds"] = time.perf_counter() - recovery
        for seconds in [120, 300, 900, 3600, 3660]:
            collect("hand", START + timedelta(seconds=seconds))
            assert_parity(
                records,
                events + [post, advance],
                "hand",
                START + timedelta(seconds=seconds),
            )
        for count in [1000, 10000]:
            start = START + timedelta(days=1 if count == 1000 else 2)
            simulation = f"trial{count}"
            values = list(
                generate(Config(5, count, 42, "pressure", start, 1, 1000, 100))
            )
            # Bounded out-of-order arrivals preserve the same event-time reference.
            shuffled = [
                x
                for pair in zip(values[::2], values[1::2], strict=True)
                for x in reversed(pair)
            ]
            # Keep the first point defined even though later arrivals are out of order.
            shuffled[:2] = values[:2]
            last = start + timedelta(seconds=((count - 1 + 59) // 60) * 60)
            advance = replace(
                values[-1],
                event_id="watermark",
                timestamp=last + timedelta(seconds=4),
                amount=1,
                outcome="settled",
            )
            # Select a funded sender for the real advancement transaction.
            final = features(values, INITIAL, values[-1].timestamp)
            sender = next(
                row["institution_id"] for row in final if row["available_liquidity"] > 0
            )
            receiver = next(bank for bank in INITIAL if bank != sender)
            advance = replace(advance, sender=sender, receiver=receiver)
            began = time.perf_counter()
            publish(
                producer, "transactions", shuffled + [advance], simulation, timeout=60
            )
            published = time.perf_counter() - began
            collect(simulation, last, timeout=120)
            elapsed = time.perf_counter() - began
            assert_parity(records, values + [advance], simulation, last)
            for seconds in [0, 60]:
                assert_parity(
                    records,
                    values + [advance],
                    simulation,
                    start + timedelta(seconds=seconds),
                )
            output = sum(row["simulation_id"] == simulation for row in records.values())
            report["workloads"].append(
                {
                    "events": count,
                    "input_seconds": published,
                    "input_events_per_second": count / published,
                    "output_records": output,
                    "event_to_final_feature_seconds": elapsed,
                    "output_records_per_second": output / elapsed,
                    "rejected_events": sum(e.outcome != "settled" for e in values),
                }
            )
        report["final_checkpoint"] = checkpoint_after(job, int(time.time() * 1000))
        report["metrics_after_restart"] = until(
            lambda: (
                m
                if (m := metrics(job))
                and any(
                    int(v) > 0 for k, v in m.items() if k.endswith("cleaned_events")
                )
                else None
            )
        )
        assert any(
            int(v) > 0
            for k, v in report["metrics_after_restart"].items()
            if k.endswith("cleaned_events")
        )
        inspector = Consumer(consumer_config(bootstrap, "liquiditygraph-flink-m31"))
        try:

            def caught_up():
                committed = inspector.committed(
                    [TopicPartition("transactions", 0)], timeout=5
                )[0].offset
                high = inspector.get_watermark_offsets(
                    TopicPartition("transactions", 0), timeout=5
                )[1]
                return (
                    {"committed": committed, "high": high, "lag": high - committed}
                    if committed == high
                    else None
                )

            report["offset_recovery"] = until(caught_up)
        finally:
            inspector.close()
        timing = [report["metrics_before_restart"], report["metrics_after_restart"]]
        total_nanos = sum(
            int(v)
            for group in timing
            for k, v in group.items()
            if k.endswith("compute_nanos")
        )
        points = sum(
            int(v)
            for group in timing
            for k, v in group.items()
            if k.endswith("compute_points")
        )
        assert total_nanos > 0 and points > 0
        report["operator_mean_point_ms"] = total_nanos / points / 1e6
        report["operator_max_point_ms"] = (
            max(
                int(v)
                for group in timing
                for k, v in group.items()
                if k.endswith("compute_max_nanos")
            )
            / 1e6
        )
        report["output_duplicates"] = duplicates
        report["state_allocated_kib"] = int(
            subprocess.check_output(["du", "-sk", str(state)], text=True).split()[0]
        )
        report["broker_allocated"] = docker(
            "exec", broker, "du", "-sk", "/var/lib/kafka/data"
        )
        if os.getenv("LG_ONLINE_RUNTIME") == "1":
            from test_online_runtime import qualify_online

            report["online"] = qualify_online(
                bootstrap, network, broker, jm, job, sample_names
            )
        report["status"] = "PASS"
    finally:
        stop.set()
        if monitor:
            monitor.join(timeout=5)
        if consumer:
            consumer.close()
        for container in reversed(created):
            try:
                Path(f".build/m31-{container.rsplit('-', 1)[-1]}.log").write_text(
                    docker("logs", container)
                )
            finally:
                docker("rm", "-f", container)
        docker("volume", "rm", volume)
        docker("network", "rm", network)
        Path(".build/m31-runtime.json").write_text(json.dumps(report, indent=2) + "\n")


def test_java_rejects_schema_overflow(tmp_path):
    gate(os.getenv("LG_FLINK_SCAN", ".build/m31-final-scan.json"))
    data = json.loads(encode(fixture()[0], "reference")[1])
    data["schema_version"] = 4294967297
    source = tmp_path / "invalid.jsonl"
    source.write_text(json.dumps(data))
    result = subprocess.run(
        [
            "java",
            "-cp",
            os.getenv(
                "LG_FLINK_CLASSPATH",
                ".build/stream-classes:.build/flink-libs/*:.build/stream-image/deps/*",
            ),
            "io.liquiditygraph.FinancialJob",
            "reference",
            str(source),
            START.isoformat(),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
