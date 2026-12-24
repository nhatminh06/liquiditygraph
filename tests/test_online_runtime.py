"""Real Redis acceptance and an extension of the qualified Kafka/Flink lifecycle."""

import concurrent.futures
import contextlib
import json
import os
import secrets
import socket
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import redis
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_flink_runtime import INITIAL, assert_parity
from test_kafka_runtime import docker
from test_online import snapshot

from liquiditygraph.bundle import load_bundle
from liquiditygraph.events import consumer_config, producer_config, publish
from liquiditygraph.features import features
from liquiditygraph.finance import Transaction
from liquiditygraph.generator import Config, generate
from liquiditygraph.ml import SCHEMA
from liquiditygraph.online import FeatureStore, connect, materialize, model_features

IMAGE = "sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def until(fn, timeout=15):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (redis.RedisError, OSError, ValueError) as exc:
            last = type(exc).__name__
        time.sleep(0.02)
    raise TimeoutError(last)


def private_file(path, text):
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as stream:
        stream.write(text)


@contextlib.contextmanager
def instance(network=None, sample_names=None):
    scan = json.loads(Path(".build/m32-redis-scan.json").read_text())
    assert scan["Metadata"]["ImageID"] == IMAGE
    assert scan["Metadata"]["OS"]["Family"] == "alpine"
    assert scan["Results"] and all(
        not r.get("Vulnerabilities") for r in scan["Results"]
    )
    assert (
        datetime.now(UTC) - datetime.fromisoformat(scan["CreatedAt"])
    ).total_seconds() < 86400
    for db in ["db", "java-db"]:
        metadata = json.loads(Path(f".build/trivy/{db}/metadata.json").read_text())
        assert datetime.now(UTC) < datetime.fromisoformat(metadata["NextUpdate"])
    assert json.loads(docker("image", "inspect", IMAGE))[0]["Architecture"] == "amd64"
    assert Path(".build/m32-redis-sbom.json").is_file()
    name = "liquiditygraph-m32-" + uuid.uuid4().hex[:8] + "-redis"
    root = Path(".build/m32-state", name).resolve()
    root.mkdir(parents=True, mode=0o700)
    data = root / "data"
    data.mkdir(mode=0o700)
    config = root / "redis.conf"
    credentials = {
        name: secrets.token_hex(24) for name in ["default", "materializer", "inference"]
    }
    private_file(
        config,
        "\n".join(
            [
                "bind 0.0.0.0",
                "protected-mode yes",
                "dir /data",
                'save ""',
                "appendonly yes",
                "appendfsync always",
                "maxmemory 256mb",
                "maxmemory-policy noeviction",
                "maxclients 64",
                "auto-aof-rewrite-min-size 8mb",
                "hide-user-data-from-log yes",
                f"user default on >{credentials['default']} ~lg:online:* +@all",
                f"user materializer on >{credentials['materializer']} ~lg:online:* +ping +hello +client|setinfo +evalsha +eval +script|load +get +hget +hgetall +hset +set +pexpire +time",
                f"user inference on >{credentials['inference']} ~lg:online:* +ping +hello +client|setinfo +hgetall",
            ]
        )
        + "\n",
    )
    port = free_port()
    created = False
    clients = []
    args = [
        "run",
        "-d",
        "--name",
        name,
        "--label",
        "project=liquiditygraph",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--memory",
        "512m",
        "--cpus",
        ".5",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,size=16m",
        "-p",
        f"127.0.0.1:{port}:6379",
        "-v",
        f"{data}:/data",
        "-v",
        f"{config}:/redis.conf:ro",
    ]
    if network:
        args += ["--network", network]
    try:
        docker(*args, IMAGE, "redis-server", "/redis.conf")
        created = True
        if sample_names is not None:
            sample_names.append(name)

        def client(role="default"):
            c = connect("127.0.0.1", port, role, credentials[role])
            clients.append(c)
            return c

        admin = client()
        until(admin.ping)
        assert admin.info("server")["redis_version"] == "7.4.12"
        with pytest.raises(redis.AuthenticationError):
            redis.Redis(host="127.0.0.1", port=port, socket_timeout=0.2).ping()
        with pytest.raises(redis.AuthenticationError):
            redis.Redis(
                host="127.0.0.1",
                port=port,
                username="inference",
                password="wrong",
                socket_timeout=0.2,
            ).ping()
        yield {
            "name": name,
            "root": root,
            "data": data,
            "port": port,
            "admin": admin,
            "client": client,
            "credentials": credentials,
        }
    finally:
        if sample_names is not None and name in sample_names:
            sample_names.remove(name)
        for c in clients:
            c.close()
            c.connection_pool.disconnect()
        if created:
            try:
                Path(".build/m32-redis.log").write_text(docker("logs", name))
            finally:
                docker("rm", "-f", name)
        config.unlink(missing_ok=True)


def renamed(row, simulation):
    row = json.loads(json.dumps(row))
    row["simulation_id"] = simulation
    point = datetime.fromisoformat(row["prediction_timestamp"])
    row["feature_id"] = (
        f"{simulation}:{row['institution_id']}:{int(point.timestamp() * 1000)}"
    )
    return row


def atomic_checks(env):
    admin = env["admin"]
    row = snapshot()
    raw = json.dumps(row).encode()
    store = FeatureStore(admin, "s")
    assert store.put(raw) == "applied"
    first = store.get("a")
    ttl = admin.pttl(store.key("a"))
    assert store.put(raw) == "duplicate" and admin.pttl(store.key("a")) <= ttl
    assert store.get("a")["materialized_timestamp"] == first["materialized_timestamp"]
    later = json.loads(raw)
    point = datetime.fromisoformat(row["prediction_timestamp"]) + timedelta(seconds=1)
    # Empty-history fixtures retain zero flows at either timestamp.
    payment = Transaction(
        "atomic-payment", 1, point, "a", "b", 23, "USD", "payment", "settled", "normal"
    )
    reference = features([payment], {"a": 1000, "b": 1000}, point)[0]
    later["available_liquidity"] = reference["available_liquidity"]
    later["utilization"] = reference["utilization"]
    later["windows"] = {w: reference[w] for w in ("60", "300", "900", "3600")}
    later["prediction_timestamp"] = point.isoformat()
    later["feature_id"] = f"s:a:{int(point.timestamp() * 1000)}"
    assert store.put(json.dumps(later).encode()) == "applied"
    changed = json.loads(json.dumps(later))
    changed["available_liquidity"] = 999
    assert store.put(json.dumps(changed).encode()) == "conflict"
    older = renamed(row, "ordering")
    newer = renamed(later, "ordering")
    ordered = FeatureStore(admin, "ordering")
    assert ordered.put(json.dumps(newer).encode()) == "applied"
    assert ordered.put(json.dumps(older).encode()) == "older"
    race = FeatureStore(admin, "race")
    old = renamed(row, "race")
    new = renamed(later, "race")
    observed = []

    def read():
        for _ in range(100):
            try:
                observed.append(race.get("a"))
            except ValueError as exc:
                assert str(exc) == "features_missing"

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        reader = pool.submit(read)
        outcomes = list(
            pool.map(race.put, [json.dumps(v).encode() for v in [old, new] * 20])
        )
        reader.result()
    assert race.get("a")["feature_id"] == new["feature_id"]
    assert all(
        list(x["features"]) == SCHEMA
        and x["feature_id"] in {old["feature_id"], new["feature_id"]}
        for x in observed
    )
    assert set(outcomes) <= {"applied", "duplicate", "older"}
    assert all(
        item["features"] in (model_features(old), model_features(new))
        for item in observed
    )
    # Explicit event-age checks are independent of storage TTL.
    with pytest.raises(ValueError, match="features_stale"):
        store.get("a", now=point.timestamp() + 301)
    expiring = renamed(row, "expiry")
    point = datetime.now(UTC).replace(
        microsecond=(datetime.now(UTC).microsecond // 1000) * 1000
    )
    expiring["prediction_timestamp"] = point.isoformat()
    expiring["feature_id"] = f"expiry:a:{int(point.timestamp() * 1000)}"
    expiry = FeatureStore(admin, "expiry", max_age=0.1, retention=0.25)
    assert expiry.put(json.dumps(expiring).encode()) == "applied"
    until(lambda: not admin.exists(expiry.key("a")))
    with pytest.raises(ValueError, match="features_missing"):
        expiry.get("a")
    assert expiry.put(json.dumps(expiring).encode()) == "stale"
    future = renamed(expiring, "future")
    point = datetime.now(UTC) + timedelta(seconds=60)
    point = point.replace(microsecond=(point.microsecond // 1000) * 1000)
    future["prediction_timestamp"] = point.isoformat()
    future["feature_id"] = f"future:a:{int(point.timestamp() * 1000)}"
    assert FeatureStore(admin, "future").put(json.dumps(future).encode()) == "future"
    # Verify the actual AOF/Lua/ACL combination before the longer pipeline trial.
    before = ordered.get("a")
    docker("restart", "-t", "5", env["name"])
    until(admin.ping)
    after = ordered.get("a")
    assert {k: v for k, v in before.items() if k != "feature_age_seconds"} == {
        k: v for k, v in after.items() if k != "feature_age_seconds"
    }
    with pytest.raises(redis.AuthenticationError):
        redis.Redis(host="127.0.0.1", port=env["port"], socket_timeout=0.2).ping()
    precision = renamed(row, "precision")
    precision["available_liquidity"] = 2**53 + 1
    exact = FeatureStore(admin, "precision")
    assert exact.put(json.dumps(precision).encode()) == "applied"
    assert exact.get("a")["features"]["available_liquidity"] == 2**53 + 1
    admin.hdel(store.key("a"), "vector")
    with pytest.raises(ValueError, match="features_invalid"):
        store.get("a")
    readonly = env["client"]("inference")
    with pytest.raises(redis.ResponseError):
        readonly.set("lg:online:forbidden", "value")
    return {
        "concurrent_updates": len(outcomes),
        "concurrent_reads": len(observed),
        "older_rejections": 1,
        "conflicts": 1,
        "expiry": True,
        "authentication_rejections": 2,
        "read_only_enforced": True,
    }


@pytest.mark.skipif(
    os.getenv("LG_REDIS_RUNTIME") != "1",
    reason="explicit real Redis qualification only",
)
def test_real_redis_atomicity():
    with instance() as env:
        atomic_checks(env)


def http(url, body=None):
    import urllib.request

    request = urllib.request.Request(
        url,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


@contextlib.contextmanager
def server(env, simulation, max_age=300):
    port = free_port()
    path = env["root"] / ("api-" + uuid.uuid4().hex + ".json")
    private_file(
        path,
        json.dumps(
            {
                "connection": {
                    "host": "127.0.0.1",
                    "port": env["port"],
                    "username": "inference",
                    "password": env["credentials"]["inference"],
                },
                "simulation_id": simulation,
                "policy": {"max_age": max_age, "retention": 600},
            }
        ),
    )
    log = (env["root"] / "api.log").open("a")
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "liquiditygraph.api:app_factory",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-access-log",
        ],
        env={
            **os.environ,
            "LG_REGISTRY": "bundle",
            "LG_DOWNLOAD": str(Path(".build/model").resolve()),
            "LG_ONLINE_CONFIG": str(path),
            "OMP_NUM_THREADS": "1",
            "OPENBLAS_NUM_THREADS": "1",
        },
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    try:
        base = f"http://127.0.0.1:{port}"
        until(lambda: http(base + "/readyz"))

        def rss(pid):
            for line in Path(f"/proc/{pid}/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
            raise RuntimeError("RSS unavailable")

        env.setdefault("api_rss_mib", []).append(rss(process.pid))
        env.setdefault("runner_rss_mib", []).append(rss(os.getpid()))
        try:
            yield base
        finally:
            env["api_rss_mib"].append(rss(process.pid))
            env["runner_rss_mib"].append(rss(os.getpid()))
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        log.close()
        path.unlink(missing_ok=True)


def qualify_online(bootstrap, network, broker, jm, job, sample_names):
    import urllib.error

    assert (
        json.loads(docker("inspect", jm))[0]["Image"]
        == "sha256:793c51d71d4336c4e0ce2dc92e72692c4a36c966e548188da72187373d4334f5"
    )
    assert (
        json.loads(docker("inspect", broker))[0]["Image"]
        == "sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb"
    )
    report = {"workloads": []}
    docker("exec", jm, "/opt/flink/bin/flink", "cancel", job)
    admin = AdminClient({"bootstrap.servers": bootstrap})
    topic = "online-features"
    for f in admin.create_topics(
        [
            NewTopic("online-transactions", num_partitions=1, replication_factor=1),
            NewTopic(topic, num_partitions=1, replication_factor=1),
        ]
    ).values():
        f.result(20)
    identity = load_bundle(".build/model")[2]
    report["model_identity"] = identity
    with instance(network, sample_names) as env:
        report["atomic"] = atomic_checks(env)
        writer = env["client"]("materializer")
        stores = {s: FeatureStore(writer, s) for s in ("online1000", "online10000")}
        failures = []
        stats = {}
        stop = threading.Event()
        durations = []

        class TimedStore:
            def __init__(self, store):
                self.store = store

            def put(self, raw):
                start = time.perf_counter()
                try:
                    return self.store.put(raw)
                finally:
                    durations.append(time.perf_counter() - start)

        mapped = {s: TimedStore(store) for s, store in stores.items()}
        group = "lg-online-" + uuid.uuid4().hex[:8]

        def run():
            try:
                stats.update(
                    materialize(
                        Consumer(consumer_config(bootstrap, group)),
                        topic,
                        mapped,
                        limit=10000,
                        timeout=180,
                        stop=stop,
                    )
                )
            except (redis.RedisError, ValueError, RuntimeError, KafkaException) as exc:
                failures.append(type(exc).__name__)

        worker = threading.Thread(target=run)
        worker.start()
        new_job = None
        try:
            output = docker(
                "exec",
                jm,
                "/opt/flink/bin/flink",
                "run",
                "-d",
                "-c",
                "io.liquiditygraph.FinancialJob",
                "/opt/flink/usrlib/cogniflow-streaming.jar",
                f"{broker}:19092",
                "online-transactions",
                topic,
                "online1000,online10000,airflow"
                if os.getenv("LG_AIRFLOW_STREAM") == "1"
                else "online1000,online10000",
            )
            import re

            new_job = re.search(r"JobID ([0-9a-f]{32})", output).group(1)
            # Recent real event times, accelerated arrivals; no fake inference clock.
            anchor = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(
                minutes=4
            )
            producer = Producer(producer_config(bootstrap))
            latest_records = {}
            for count in [1000, 10000]:
                simulation = f"online{count}"
                start = anchor + timedelta(minutes=0 if count == 1000 else 2)
                events = list(
                    generate(Config(5, count, 42, "pressure", start, 0.001, 1000, 100))
                )
                point = start + timedelta(minutes=1)
                final = features(events, INITIAL, events[-1].timestamp)
                sender = next(
                    x["institution_id"] for x in final if x["available_liquidity"] > 0
                )
                receiver = next(k for k in INITIAL if k != sender)
                advance = replace(
                    events[-1],
                    event_id="watermark",
                    timestamp=point + timedelta(seconds=4),
                    sender=sender,
                    receiver=receiver,
                    amount=1,
                    outcome="settled",
                )
                began = time.perf_counter()
                publish(
                    producer,
                    "online-transactions",
                    events + [advance],
                    simulation,
                    timeout=60,
                )
                store = stores[simulation]
                until(
                    lambda store=store, point=point: all(
                        store.get(bank)["feature_timestamp"]
                        == point.isoformat().replace("+00:00", "Z")
                        for bank in INITIAL
                    ),
                    timeout=90,
                )
                materialized = time.perf_counter() - began
                records = {}
                for bank in INITIAL:
                    raw = env["admin"].hget(store.key(bank), "snapshot")
                    row = json.loads(raw)
                    records[row["feature_id"]] = row
                    latest_records[bank] = row
                assert_parity(records, events + [advance], simulation, point)
                api_lat = []
                prediction_lat = []
                with server(env, simulation) as base:
                    for bank in INITIAL:
                        snapshot = store.get(bank)
                        assert list(snapshot["features"]) == SCHEMA
                        t = time.perf_counter()
                        online = http(
                            base + "/v1/predict/institution",
                            {"schema_version": 1, "institution_id": bank},
                        )
                        api_lat.append(time.perf_counter() - t)
                        t = time.perf_counter()
                        direct = http(
                            base + "/v1/predict",
                            {"schema_version": 1, "features": snapshot["features"]},
                        )
                        prediction_lat.append(time.perf_counter() - t)
                        assert online["probability"] == pytest.approx(
                            direct["probability"], abs=1e-14
                        )
                        assert (
                            online["model"] == identity["model"]
                            and online["version"] == identity["version"]
                        )
                        assert (
                            online["feature_id"] == snapshot["feature_id"]
                            and 0 <= online["feature_age_seconds"] <= 300
                        )
                    # A complete but old snapshot is rejected under a tighter policy.
                    with pytest.raises(urllib.error.HTTPError) as error:
                        http(
                            base + "/v1/predict/institution",
                            {"schema_version": 1, "institution_id": "missing"},
                        )
                    assert error.value.code == 404
                report["workloads"].append(
                    {
                        "events": count,
                        "event_to_redis_seconds": materialized,
                        "institution_api_seconds": api_lat,
                        "direct_prediction_seconds": prediction_lat,
                        "feature_age_seconds": store.get(next(iter(INITIAL)))[
                            "feature_age_seconds"
                        ],
                    }
                )
            stop.set()
            worker.join(timeout=10)
            assert not worker.is_alive() and not failures
            report["materialization"] = stats
            report["write_seconds"] = durations
            store = stores["online10000"]
            bank = next(iter(INITIAL))
            raw = json.dumps(
                latest_records[bank], sort_keys=True, separators=(",", ":")
            ).encode()
            snapshot = store.get(bank)
            read = []
            writes = []
            for _ in range(1000):
                t = time.perf_counter()
                store.get(bank)
                read.append(time.perf_counter() - t)
                t = time.perf_counter()
                assert store.put(raw) == "duplicate"
                writes.append(time.perf_counter() - t)
            report["read_seconds"] = read
            report["duplicate_write_seconds"] = writes
            with server(env, "online10000", max_age=0.01) as base:
                with pytest.raises(urllib.error.HTTPError) as error:
                    http(
                        base + "/v1/predict/institution",
                        {"schema_version": 1, "institution_id": bank},
                    )
                assert error.value.code == 409
            restart = time.perf_counter()
            docker("restart", "-t", "5", env["name"])
            until(env["admin"].ping)
            after = store.get(bank)
            assert {k: v for k, v in after.items() if k != "feature_age_seconds"} == {
                k: v for k, v in snapshot.items() if k != "feature_age_seconds"
            }
            assert after["feature_age_seconds"] >= snapshot["feature_age_seconds"]
            report["redis_restart_seconds"] = time.perf_counter() - restart

            # Seed a real group at the end, then fail its commit after an actual Redis update.
            def seed(group):
                c = Consumer(consumer_config(bootstrap, group))
                try:
                    high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)[
                        1
                    ]
                    c.assign([TopicPartition(topic, 0, high)])
                    c.commit(
                        offsets=[TopicPartition(topic, 0, high)], asynchronous=False
                    )
                    return high
                finally:
                    c.close()

            def replay_payload():
                producer.produce(
                    topic, key=latest_records[bank]["feature_id"].encode(), value=raw
                )
                assert producer.flush(5) == 0

            # Create a genuine fresh-write crash window in this owned test namespace.
            target = store.key(bank)
            receipts = list(env["admin"].scan_iter(match=target + ":receipt:*"))
            env["admin"].delete(target, *receipts)
            initial_writes = []

            class FreshWrite:
                def put(self, record):
                    outcome = store.put(record)
                    assert outcome == "applied"
                    initial_writes.append(outcome)
                    return outcome

            crash_group = "crash-" + uuid.uuid4().hex[:8]
            position = seed(crash_group)
            replay_payload()

            class CrashConsumer:
                def __init__(self):
                    self.client = Consumer(consumer_config(bootstrap, crash_group))

                def subscribe(self, t):
                    self.client.subscribe(t)

                def poll(self, t):
                    return self.client.poll(t)

                def commit(self, **kwargs):
                    raise RuntimeError("injected failure before Kafka commit")

                def close(self):
                    self.client.close()

            with pytest.raises(RuntimeError):
                materialize(
                    CrashConsumer(),
                    topic,
                    {"online10000": FreshWrite()},
                    limit=1,
                    timeout=15,
                )
            assert initial_writes == ["applied"]
            report["crash_initial_outcome"] = "applied"
            assert store.get(bank)["feature_id"] == snapshot["feature_id"]
            check = Consumer(consumer_config(bootstrap, crash_group))
            try:
                assert (
                    check.committed([TopicPartition(topic, 0)], timeout=5)[0].offset
                    == position
                )
            finally:
                check.close()
            replay = materialize(
                Consumer(consumer_config(bootstrap, crash_group)),
                topic,
                stores,
                limit=1,
                timeout=15,
            )
            assert replay["duplicate"] == 1
            report["crash_replay"] = replay
            with server(env, "online10000") as base:
                outage_group = "outage-" + uuid.uuid4().hex[:8]
                position = seed(outage_group)
                docker("stop", "-t", "5", env["name"])
                replay_payload()
                with pytest.raises(urllib.error.HTTPError) as unavailable:
                    http(
                        base + "/v1/predict/institution",
                        {"schema_version": 1, "institution_id": bank},
                    )
                assert unavailable.value.code == 503
                with pytest.raises(redis.RedisError):
                    materialize(
                        Consumer(consumer_config(bootstrap, outage_group)),
                        topic,
                        stores,
                        limit=1,
                        timeout=15,
                    )
                check = Consumer(consumer_config(bootstrap, outage_group))
                try:
                    assert (
                        check.committed([TopicPartition(topic, 0)], timeout=5)[0].offset
                        == position
                    )
                finally:
                    check.close()
                recovery = time.perf_counter()
                docker("start", env["name"])
                until(env["admin"].ping)
                recovered = materialize(
                    Consumer(consumer_config(bootstrap, outage_group)),
                    topic,
                    stores,
                    limit=1,
                    timeout=15,
                )
                assert recovered["duplicate"] == 1
                report["outage_recovery_seconds"] = time.perf_counter() - recovery
                assert (
                    http(
                        base + "/v1/predict/institution",
                        {"schema_version": 1, "institution_id": bank},
                    )["feature_id"]
                    == snapshot["feature_id"]
                )
                report["api_outage_recovery"] = True
            producer.produce(topic, key=b"bad", value=b"{}")
            assert producer.flush(5) == 0
            replay = materialize(
                Consumer(consumer_config(bootstrap, group)),
                topic,
                stores,
                limit=3,
                timeout=15,
            )
            assert replay["duplicate"] == 2 and replay["invalid"] == 1
            check = Consumer(consumer_config(bootstrap, group))
            try:
                committed = check.committed([TopicPartition(topic, 0)], timeout=5)[
                    0
                ].offset
                high = check.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)[
                    1
                ]
                assert high == committed
                report["materialization_lag"] = high - committed
            finally:
                check.close()
            if os.getenv("LG_AIRFLOW_STREAM") == "1":
                from test_airflow_runtime import qualify_stream

                with server(env, "airflow") as base:
                    report["airflow"] = qualify_stream(
                        {
                            "bootstrap": bootstrap,
                            "source": "online-transactions",
                            "features_topic": topic,
                            "group": "airflow-" + uuid.uuid4().hex[:8],
                            "api_url": base,
                            "connection": {
                                "host": "127.0.0.1",
                                "port": env["port"],
                                "username": "materializer",
                                "password": env["credentials"]["materializer"],
                            },
                        }
                    )
            report["memory"] = env["admin"].info("memory")["used_memory"]
            report["persistence_kib"] = int(
                subprocess.check_output(
                    ["du", "-sk", str(env["data"])], text=True
                ).split()[0]
            )
            report["api_rss_mib"] = max(env["api_rss_mib"])
            report["runner_rss_mib"] = max(env["runner_rss_mib"])
            report["status"] = "PASS"
        finally:
            stop.set()
            worker.join(timeout=10)
            if new_job:
                docker("exec", jm, "/opt/flink/bin/flink", "cancel", new_job)
            Path(".build/m32-runtime.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
    return report
