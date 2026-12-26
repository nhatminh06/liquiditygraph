"""Bounded synthetic experiments with frozen run partitions and trusted artifacts."""

import hashlib
import json
import pickle
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np

from .features import training_rows
from .generator import Config, generate

SCHEMA = ["available_liquidity", "utilization"] + [
    f"{w}.{f}"
    for w in (60, 300, 900, 3600)
    for f in (
        "incoming",
        "outgoing",
        "net_cash_flow",
        "rolling_net_outflow",
        "transaction_count",
        "rejected_ratio",
        "volatility",
    )
]


def build_dataset(seed, runs_per_scenario=12, points=40):
    if runs_per_scenario < 3 or points < 1:
        raise ValueError("need at least three runs and positive sampling count")
    rows = []
    start = datetime(2026, 1, 1, tzinfo=UTC)
    for scenario_index, scenario in enumerate(("normal", "pressure", "elevated")):
        for run in range(runs_per_scenario):
            split = (
                ("train", "train", "train", "validation", "test")[run % 5]
                if runs_per_scenario >= 5
                else ("train", "validation", "test")[run]
            )
            run_seed = seed + scenario_index * 100000 + run
            interval = 2 if scenario == "elevated" else 10
            count = max(1000, (points * 60 + 900) // interval + 2)
            config = Config(5, count, run_seed, scenario, start, 10, 1000, 100)
            events = list(generate(config))
            times = [start + timedelta(seconds=i * 60) for i in range(points)]
            initial = {f"institution-{i:03d}": 1000 for i in range(5)}
            for row in training_rows(events, initial, times):
                rows.append(
                    {**row, "run_id": f"{scenario_index}-{run}", "split": split}
                )
    return rows


def matrix(rows, schema=None):
    if schema is not None and schema != SCHEMA:
        raise ValueError("unexpected feature ordering")
    try:
        data = np.array(
            [
                [
                    r[key]
                    if "." not in key
                    else r[key.split(".")[0]][key.split(".")[1]]
                    for key in SCHEMA
                ]
                for r in rows
            ],
            dtype=float,
        )
    except (KeyError, TypeError) as exc:
        raise ValueError("missing or invalid features") from exc
    if not np.isfinite(data).all():
        raise ValueError("non-finite features")
    return data


def probabilities(model, x):
    if isinstance(model, float):
        return np.full(len(x), model)
    if isinstance(model, str) and model == "persistence":
        return (x[:, 1] > 0.8).astype(float)
    return model.predict_proba(x)[:, 1]


def read_dataset(path, expected_sha256):
    blob = Path(path).read_bytes()
    if not expected_sha256 or hashlib.sha256(blob).hexdigest() != expected_sha256:
        raise ValueError("dataset checksum mismatch")
    rows = [json.loads(line) for line in blob.splitlines()]
    runs = {}
    previous = {}
    for row in rows:
        if (
            row.get("split") not in {"train", "validation", "test"}
            or row.get("provenance") != "synthetic"
            or type(row.get("label")) is not int
            or row["label"] not in (0, 1)
        ):
            raise ValueError("invalid dataset partition or label")
        run = row["run_id"]
        if run in runs and runs[run] != row["split"]:
            raise ValueError("run crosses partitions")
        runs[run] = row["split"]
        timestamp = datetime.fromisoformat(row["prediction_timestamp"])
        if timestamp.tzinfo is None or (run in previous and timestamp < previous[run]):
            raise ValueError("invalid temporal ordering")
        previous[run] = timestamp
    matrix(rows, SCHEMA)
    if set(runs.values()) != {"train", "validation", "test"}:
        raise ValueError("missing partition")
    return rows


def run_experiment(
    seed,
    output,
    runs_per_scenario=12,
    points=40,
    dataset=None,
    expected_sha256=None,
    dvc_identity=None,
):
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    from threadpoolctl import threadpool_limits

    from .evaluation import metrics

    if dataset is not None and not dvc_identity:
        raise ValueError("missing DVC identity")
    rows = (
        read_dataset(dataset, expected_sha256)
        if dataset is not None
        else build_dataset(seed, runs_per_scenario, points)
    )
    partitions = {
        s: [r for r in rows if r["split"] == s] for s in ("train", "validation", "test")
    }
    x = {s: matrix(r) for s, r in partitions.items()}
    y = {s: np.array([r["label"] for r in rr]) for s, rr in partitions.items()}
    models = {
        "prevalence": float(y["train"].mean()),
        "persistence": "persistence",
        "logistic": make_pipeline(
            StandardScaler(), LogisticRegression(max_iter=300, random_state=seed)
        ),
        "histogram": HistGradientBoostingClassifier(
            max_iter=40,
            max_leaf_nodes=7,
            max_depth=3,
            random_state=seed,
            early_stopping=False,
        ),
    }
    report = {
        "seed": seed,
        "schema": SCHEMA,
        "configuration": {
            "runs_per_scenario": runs_per_scenario,
            "points": points,
            "horizon_seconds": 900,
            "threshold": 0.2,
        },
        "dataset_sha256": hashlib.sha256(
            json.dumps(rows, sort_keys=True).encode()
        ).hexdigest(),
        "partitions": {
            s: {
                "rows": len(rr),
                "positive": int(y[s].sum()),
                "runs": sorted({r["run_id"] for r in rr}),
            }
            for s, rr in partitions.items()
        },
        "models": {},
    }
    for split, subset in partitions.items():
        report["partitions"][split]["scenarios"] = {
            scenario: {
                "rows": sum(r["scenario"] == scenario for r in subset),
                "positive": sum(
                    r["label"] for r in subset if r["scenario"] == scenario
                ),
            }
            for scenario in ("normal", "pressure", "elevated")
        }
    if dataset is not None:
        report["consumed_dataset"] = {
            "sha256": expected_sha256,
            "dvc_identity": dvc_identity,
        }
    thresholds = {}
    with threadpool_limits(limits=1):
        for name, model in models.items():
            start = time.perf_counter()
            if name in ("logistic", "histogram"):
                model.fit(x["train"], y["train"])
            fit_seconds = time.perf_counter() - start
            validation = probabilities(model, x["validation"])
            threshold = (
                max(
                    (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9),
                    key=lambda t: metrics(y["validation"], validation, t)["f1"],
                )
                if name in ("logistic", "histogram")
                else 0.5
            )
            thresholds[name] = threshold
            start = time.perf_counter()
            p = probabilities(model, x["test"])
            latency = time.perf_counter() - start
            subsets = {
                scenario: np.array(
                    [r["scenario"] == scenario for r in partitions["test"]]
                )
                for scenario in ("normal", "pressure", "elevated")
            }
            subsets["not_currently_stressed"] = x["test"][:, 1] <= 0.8
            subsets["currently_stressed"] = x["test"][:, 1] > 0.8
            report["models"][name] = {
                "test": metrics(y["test"], p, threshold),
                "subgroups": {
                    s: metrics(y["test"][mask], p[mask], threshold)
                    for s, mask in subsets.items()
                },
                "threshold": threshold,
                "fit_seconds": fit_seconds,
                "inference_seconds": latency,
                "artifact_bytes": len(pickle.dumps(model, protocol=5)),
            }
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    payload = {
        "seed": seed,
        "models": models,
        "schema": SCHEMA,
        "thresholds": thresholds,
    }
    blob = pickle.dumps(payload, protocol=5)
    (output / "model.pkl").write_bytes(blob)
    report["model_sha256"] = hashlib.sha256(blob).hexdigest()
    (output / "metadata.json").write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n"
    )
    loaded = load_artifact(output, trusted=True)
    with threadpool_limits(limits=1):
        for name, model in models.items():
            assert np.array_equal(
                probabilities(model, x["test"]),
                probabilities(loaded["models"][name], x["test"]),
            )
    return report


def load_artifact(path, trusted=False):
    if not trusted:
        raise ValueError("pickle loading requires explicit trust in artifact origin")
    path = Path(path)
    metadata = json.loads((path / "metadata.json").read_text())
    required = {
        "schema",
        "dataset_sha256",
        "partitions",
        "configuration",
        "model_sha256",
        "models",
        "seed",
    }
    if not required <= metadata.keys() or metadata["schema"] != SCHEMA:
        raise ValueError("missing or invalid model metadata")
    if set(metadata["partitions"]) != {"train", "validation", "test"}:
        raise ValueError("invalid partition identity")
    if "consumed_dataset" in metadata and not all(
        metadata["consumed_dataset"].get(k) for k in ("sha256", "dvc_identity")
    ):
        raise ValueError("missing consumed dataset identity")
    blob = (path / "model.pkl").read_bytes()
    if hashlib.sha256(blob).hexdigest() != metadata["model_sha256"]:
        raise ValueError("artifact checksum mismatch")
    return pickle.loads(
        blob
    )  # Trusted local artifacts only; checksum is not authentication.


def evaluate(path, trusted=False):
    from threadpoolctl import threadpool_limits

    from .evaluation import metrics

    payload = load_artifact(path, trusted)
    report = json.loads((Path(path) / "metadata.json").read_text())
    rows = build_dataset(
        payload["seed"],
        **{k: report["configuration"][k] for k in ("runs_per_scenario", "points")},
    )
    if (
        hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
        != report["dataset_sha256"]
    ):
        raise ValueError("dataset changed")
    test = [r for r in rows if r["split"] == "test"]
    x = matrix(test, payload["schema"])
    y = [r["label"] for r in test]
    with threadpool_limits(limits=1):
        return {
            name: metrics(y, probabilities(model, x), payload["thresholds"][name])
            for name, model in payload["models"].items()
        }
