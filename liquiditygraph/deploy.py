"""Bounded synthetic producer and observable online materializer entry points."""

import argparse
import json
import os
import re
import signal
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest
from redis.exceptions import RedisError

from .events import consumer_config, producer_config, publish_synthetic


def _simulation_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
        raise ValueError("invalid simulation identity")


def stage_config(source, target, expected_simulation):
    """Copy a group-readable projected Secret into a private pod-local file."""
    _simulation_id(expected_simulation)
    source, target = Path(source), Path(target)
    if source.stat().st_mode & 0o007:
        raise ValueError("world-readable Secret refused")
    with source.open("rb") as incoming:
        data = incoming.read(65537)
        if len(data) > 65536:
            raise ValueError("Secret too large")
    try:
        config = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid Secret config") from exc
    if (
        not isinstance(config, dict)
        or config.get("simulation_id") != expected_simulation
    ):
        raise ValueError("simulation identity mismatch")
    with open(
        target, "xb", opener=lambda p, flags: os.open(p, flags, 0o600)
    ) as outgoing:
        outgoing.write(data)


def prepare_topics(admin, transactions, features):
    from confluent_kafka.admin import NewTopic

    names = (transactions, features)
    if any(not name or not name.replace("-", "").isalnum() for name in names):
        raise ValueError("invalid topic name")
    existing = admin.list_topics(timeout=10).topics
    for name in names:
        if name in existing:
            if len(existing[name].partitions) != 1:
                raise ValueError("single partition required")
            continue
        admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[
            name
        ].result(20)


class MaterializerStatus:
    def __init__(self, redis_client=None):
        self.ready = False
        self.redis_client = redis_client
        self.registry = CollectorRegistry()
        self.counters = {
            name: Counter(
                f"lg_materializer_{name}_total",
                f"Materializer {name}",
                registry=self.registry,
            )
            for name in ("received", "applied", "duplicate", "invalid", "failures")
        }
        self.redis_available = Gauge(
            "lg_materializer_redis_available",
            "Whether the materializer can reach Redis",
            registry=self.registry,
        )

    def observe(self, result, failures):
        if result is None:
            self.ready = False
            self.counters["failures"].inc()
            return
        self.ready = failures == 0
        for name, counter in self.counters.items():
            if name != "failures":
                counter.inc(result.get(name, 0))

    def response(self, path):
        if path == "/healthz":
            return 200, b'{"status":"alive"}\n'
        if path == "/readyz":
            online = self.ready
            if self.redis_client is None:
                self.redis_available.set(0)
            elif online:
                try:
                    online = bool(self.redis_client.ping())
                except RedisError:
                    online = False
                self.redis_available.set(1 if online else 0)
            return (200 if online else 503), (
                b'{"status":"ready"}\n' if online else b'{"status":"unavailable"}\n'
            )
        if path == "/metrics":
            return 200, generate_latest(self.registry)
        return 404, b"not found\n"


def serve_status(status, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            code, body = status.response(self.path)
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    return ThreadingHTTPServer(("0.0.0.0", port), Handler)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    staging = commands.add_parser("stage")
    staging.add_argument("--source", required=True)
    staging.add_argument("--target", required=True)
    staging.add_argument("--simulation", required=True)
    producer = commands.add_parser("produce")
    for name in ("bootstrap", "transactions", "features", "simulation", "start"):
        producer.add_argument("--" + name, required=True)
    producer.add_argument("--seed", type=int, default=42)
    producer.add_argument("--count", type=int, default=1000)
    materializer = commands.add_parser("materialize")
    for name in ("bootstrap", "features", "group", "config"):
        materializer.add_argument("--" + name, required=True)
    materializer.add_argument("--simulation", required=True)
    materializer.add_argument("--port", type=int, default=8082)
    args = parser.parse_args()
    if args.command == "stage":
        stage_config(args.source, args.target, args.simulation)
        return
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient

    if args.command == "produce":
        prepare_topics(
            AdminClient({"bootstrap.servers": args.bootstrap}),
            args.transactions,
            args.features,
        )
        delivered = publish_synthetic(
            Producer(producer_config(args.bootstrap)),
            args.transactions,
            simulation_id=args.simulation,
            seed=args.seed,
            count=args.count,
            start=datetime.fromisoformat(args.start),
        )
        print(
            json.dumps(
                {
                    "event": "synthetic_published",
                    "count": len(delivered),
                    "simulation": args.simulation,
                }
            )
        )
        return
    from .online import from_config, run_materializer

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    store = from_config(args.config, expected_simulation=args.simulation)
    status = MaterializerStatus(store.client)
    server = serve_status(status, args.port)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        run_materializer(
            lambda: Consumer(consumer_config(args.bootstrap, args.group)),
            args.features,
            store,
            seconds=5,
            stop=stop,
            report=status.observe,
        )
    finally:
        status.ready = False
        server.shutdown()
        server.server_close()
        store.close()


if __name__ == "__main__":
    main()
