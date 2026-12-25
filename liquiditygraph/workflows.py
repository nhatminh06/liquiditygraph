"""Bounded local reference tasks; Airflow never owns financial or ML algorithms."""

import fcntl
import hashlib
import json
import os
import subprocess
import sys
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from .batch import reconcile
from .features import training_rows
from .finance import Transaction
from .generator import Config, export, validate_dataset
from .ml import load_artifact, read_dataset, run_experiment

DATASET_SHA = "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88"
STAGES = {
    "dataset": ("generate", "validate", "features", "qualify"),
    "model": ("restore", "validate", "train", "register"),
    "stream": ("readiness", "publish", "verify", "report"),
}


def write(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, allow_nan=False) + "\n")
    temporary.replace(path)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def transactions(path):
    validate_dataset(path)
    manifest = json.loads(Path(str(path) + ".manifest.json").read_text())
    events = []
    for line in path.read_text().splitlines():
        row = json.loads(line)
        row["timestamp"] = datetime.fromisoformat(row["timestamp"])
        events.append(Transaction(**row))
    initial = {f"institution-{i:03d}": 1000 for i in range(5)}
    ordered, balances = reconcile(events, initial)
    if balances != manifest["final_balances"]:
        raise ValueError("independent financial reconciliation mismatch")
    return ordered, initial


def dataset_task(stage, root, conf):
    sources = [root / f"transactions-{i}.jsonl" for i in range(3)]
    start = datetime(2026, 1, 1, tzinfo=UTC)
    identity_path = root / "generated.json"
    if stage == "generate" and not identity_path.exists():
        # The commit marker is last: interrupted generation can safely replay.
        for i, path in enumerate(sources):
            temporary = path.with_suffix(".partial")
            export(
                Config(
                    5,
                    conf["transactions"],
                    conf["seed"] + i,
                    "normal",
                    start,
                    10,
                    1000,
                    100,
                ),
                temporary,
            )
            temporary.replace(path)
            Path(str(temporary) + ".manifest.json").replace(
                Path(str(path) + ".manifest.json")
            )
        write(
            identity_path,
            {"configuration": conf, "transactions": [digest(p) for p in sources]},
        )
    if json.loads(identity_path.read_text()) != {
        "configuration": conf,
        "transactions": [digest(p) for p in sources],
    }:
        raise ValueError("generated dataset identity mismatch")
    histories = [transactions(path) for path in sources]
    if stage in {"generate", "validate"}:
        return
    destination = root / "features.jsonl"
    if stage == "features":
        rows = []
        for i, (events, initial) in enumerate(histories):
            points = [start + timedelta(seconds=j * 60) for j in range(4)]
            rows.extend(
                {**r, "run_id": str(i), "split": ("train", "validation", "test")[i]}
                for r in training_rows(events, initial, points)
            )
        blob = "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows)
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(blob)
        temporary.replace(destination)
        write(root / "features-identity.json", {"sha256": digest(destination)})
        return
    checksum = json.loads((root / "features-identity.json").read_text())["sha256"]
    rows = read_dataset(destination, checksum)
    write(
        root / "qualified.json",
        {
            "dataset_sha256": checksum,
            "transactions": [digest(p) for p in sources],
            "partitions": dict(Counter(r["split"] for r in rows)),
            "provenance": "synthetic",
            "execution": "local Python reference; Spark/MinIO/Trino disabled",
            "configuration": conf,
        },
    )


def model_task(stage, root, key):
    from .evaluation import metrics
    from .lifecycle import client, track
    from .ml import SCHEMA, matrix, probabilities

    dataset = root / "training.jsonl"
    pointer = Path("data/training.jsonl.dvc").read_text()
    if stage == "restore" and not dataset.exists():
        temporary = root / "restored.jsonl"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "dvc",
                "get",
                ".",
                "data/training.jsonl",
                "-o",
                str(temporary),
                "--force",
            ],
            check=True,
            env={**os.environ, "DVC_SITE_CACHE_DIR": str(root / "dvc-site")},
        )
        read_dataset(temporary, DATASET_SHA)
        temporary.replace(dataset)
    rows = read_dataset(dataset, DATASET_SHA)
    if stage in {"restore", "validate"}:
        return
    model = root / "model"
    if stage == "train" and not (model / "metadata.json").exists():
        run_experiment(
            42,
            model,
            dataset=dataset,
            expected_sha256=DATASET_SHA,
            dvc_identity=pointer,
        )
    payload = load_artifact(model, trusted=True)
    metadata = json.loads((model / "metadata.json").read_text())
    if metadata.get("consumed_dataset") != {
        "sha256": DATASET_SHA,
        "dvc_identity": pointer,
    }:
        raise ValueError("workflow model lineage mismatch")
    if stage == "train":
        return
    validation = [r for r in rows if r["split"] == "validation"]
    x = matrix(validation, SCHEMA)
    evaluation = {
        name: metrics(
            [r["label"] for r in validation],
            probabilities(payload["models"][name], x),
            payload["thresholds"][name],
        )
        for name in ("logistic", "histogram")
    }
    identity = track(model, root / "registry", idempotency_key=key)
    api = client(root / "registry")
    runs = {
        name: api.get_model_version("liquiditygraph-" + name, version).run_id
        for name, version in identity["versions"].items()
    }
    write(
        root / "evaluation.json",
        {
            **identity,
            "runs": runs,
            "dataset_sha256": DATASET_SHA,
            "consumed_dataset": metadata["consumed_dataset"],
            "model_sha256": metadata["model_sha256"],
            "validation": evaluation,
            "status": "candidate; explicit promotion required",
        },
    )


def stream_task(stage, root):
    """Finite verification against an explicitly started, private localhost profile."""
    import math
    import urllib.request
    from dataclasses import replace

    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient

    from .batch import feature_oracle
    from .bundle import load_bundle
    from .events import consumer_config, producer_config, publish
    from .features import features
    from .generator import generate
    from .ml import SCHEMA, probabilities
    from .online import FeatureStore, connect, materialize

    profile = Path(".build/airflow-stream.json")
    if not profile.is_file() or profile.stat().st_mode & 0o077:
        raise ValueError("private qualified streaming profile required")
    config = json.loads(profile.read_text())
    if (
        not config["bootstrap"].startswith("127.0.0.1:")
        or config["connection"]["host"] != "127.0.0.1"
        or not config["api_url"].startswith("http://127.0.0.1:")
    ):
        raise ValueError("isolated localhost profile required")
    simulation = "airflow"

    def http(path, body=None):
        request = urllib.request.Request(
            config["api_url"] + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)

    store = FeatureStore(connect(**config["connection"]), simulation)
    try:
        if stage == "readiness":
            topics = (
                AdminClient({"bootstrap.servers": config["bootstrap"]})
                .list_topics(timeout=5)
                .topics
            )
            if (
                not {config["source"], config["features_topic"]} <= set(topics)
                or not store.client.ping()
            ):
                raise ValueError("streaming services not ready")
            http("/readyz")
            if (root / "stream-plan.json").exists():
                return
            point = datetime.now(UTC).replace(second=0, microsecond=0)
            write(
                root / "stream-plan.json",
                {"point": point.isoformat(), "count": 1000, "simulation": simulation},
            )
            return
        plan = json.loads((root / "stream-plan.json").read_text())
        point = datetime.fromisoformat(plan["point"])
        initial = {f"institution-{i:03d}": 1000 for i in range(5)}
        events = list(
            generate(
                Config(
                    5,
                    1000,
                    42,
                    "pressure",
                    point - timedelta(seconds=30),
                    0.001,
                    1000,
                    100,
                )
            )
        )
        final = features(events, initial, events[-1].timestamp)
        sender = next(
            r["institution_id"] for r in final if r["available_liquidity"] > 0
        )
        advance = replace(
            events[-1],
            event_id="watermark",
            timestamp=point + timedelta(seconds=4),
            sender=sender,
            receiver=next(k for k in initial if k != sender),
            amount=1,
            outcome="settled",
        )
        if stage == "publish":
            publish(
                Producer(producer_config(config["bootstrap"])),
                config["source"],
                events + [advance],
                simulation,
                timeout=30,
            )
            return
        if stage == "report":
            report = json.loads((root / "stream-verification.json").read_text())
            if not report["parity"] or report["lag"] != 0:
                raise ValueError("stream verification incomplete")
            return
        group = config["group"]
        stats = materialize(
            Consumer(consumer_config(config["bootstrap"], group)),
            config["features_topic"],
            {simulation: store},
            limit=10000,
            timeout=30,
        )
        oracle = feature_oracle(events, initial, point)
        reference = features(events, initial, point)
        import numpy as np

        payload, _, bundle_identity = load_bundle(".build/model")
        model_name = bundle_identity["model"].removeprefix("liquiditygraph-")
        predictions = []
        for expected, independent in zip(reference, oracle, strict=True):
            snapshot = store.get(expected["institution_id"])
            if datetime.fromisoformat(snapshot["feature_timestamp"]) != point:
                raise ValueError("incorrect materialization point")
            for name in SCHEMA:

                def value(row, name=name):
                    a, *b = name.split(".")
                    return row[a][b[0]] if b else row[a]

                if not math.isclose(
                    snapshot["features"][name],
                    value(expected),
                    rel_tol=1e-12,
                    abs_tol=1e-12,
                ) or not math.isclose(
                    value(expected), value(independent), rel_tol=1e-12, abs_tol=1e-12
                ):
                    raise ValueError("independent streaming feature parity failure")
            online = http(
                "/v1/predict/institution",
                {"schema_version": 1, "institution_id": expected["institution_id"]},
            )
            direct = http(
                "/v1/predict", {"schema_version": 1, "features": snapshot["features"]}
            )
            independent_probability = float(
                probabilities(
                    payload["models"][model_name],
                    np.array(
                        [[snapshot["features"][name] for name in SCHEMA]], dtype=float
                    ),
                )[0]
            )
            if (online["model"], str(online["version"])) != (
                bundle_identity["model"],
                str(bundle_identity["version"]),
            ) or not math.isclose(
                online["probability"], independent_probability, abs_tol=1e-14, rel_tol=0
            ):
                raise ValueError("independent model-bundle inference parity failure")
            if (
                not math.isclose(
                    online["probability"],
                    direct["probability"],
                    abs_tol=1e-14,
                    rel_tol=0,
                )
                or online["feature_id"] != snapshot["feature_id"]
            ):
                raise ValueError("streaming inference parity failure")
            predictions.append(
                {
                    "institution": expected["institution_id"],
                    "probability": online["probability"],
                    "independent_probability": independent_probability,
                    "model": online["model"],
                    "version": online["version"],
                }
            )
        consumer = Consumer(consumer_config(config["bootstrap"], group))
        try:
            partition = TopicPartition(config["features_topic"], 0)
            high = consumer.get_watermark_offsets(partition, timeout=5)[1]
            offset = consumer.committed([partition], timeout=5)[0].offset
            if offset != high:
                raise ValueError("streaming consumer lag")
        finally:
            consumer.close()
        write(
            root / "stream-verification.json",
            {
                **plan,
                "parity": True,
                "lag": high - offset,
                "materialization": stats,
                "model_identity": bundle_identity,
                "predictions": predictions,
            },
        )
    finally:
        store.close()


def execute(kind, stage, conf, base):
    if kind not in STAGES or stage not in STAGES[kind] or not isinstance(conf, dict):
        raise ValueError("invalid workflow task")
    allowed = {"transactions", "seed"} if kind == "dataset" else set()
    if set(conf) - allowed:
        raise ValueError("unknown workflow configuration")
    conf = {"transactions": 1000, "seed": 42, **conf} if kind == "dataset" else conf
    if kind == "dataset" and (
        type(conf["transactions"]) is not int
        or not 100 <= conf["transactions"] <= 10000
        or type(conf["seed"]) is not int
        or not 0 <= conf["seed"] <= 2**31
    ):
        raise ValueError("invalid bounded workflow configuration")
    code = hashlib.sha256(
        b"".join(p.read_bytes() for p in sorted(Path(__file__).parent.glob("*.py")))
    ).hexdigest()
    key = hashlib.sha256(
        json.dumps(
            [
                kind,
                conf,
                code,
                os.environ.get("LG_WORKFLOW_RUN") if kind == "stream" else None,
            ],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    root = Path(base) / kind / key
    root.mkdir(parents=True, exist_ok=True)
    with (root / "task.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if kind == "dataset":
            dataset_task(stage, root, conf)
        elif kind == "model":
            model_task(stage, root, key)
        else:
            stream_task(stage, root)
        print(
            json.dumps(
                {
                    "workflow": kind,
                    "task": stage,
                    "artifact_key": key,
                    "airflow_run": os.environ.get("LG_WORKFLOW_RUN"),
                    "status": "success",
                }
            ),
            flush=True,
        )
    return root


if __name__ == "__main__":
    execute(
        sys.argv[1],
        sys.argv[2],
        json.loads(os.environ.get("LG_WORKFLOW_CONF", "{}")),
        Path(".build/workflows"),
    )
