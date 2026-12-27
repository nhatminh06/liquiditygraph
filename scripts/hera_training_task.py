"""Finite synthetic training stages for the private Hera workflow."""

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

from liquiditygraph.evaluation import metrics
from liquiditygraph.ml import (
    SCHEMA,
    load_artifact,
    matrix,
    probabilities,
    read_dataset,
    run_experiment,
)

ROOT = Path("/work")
DATASET = Path("/work/training.jsonl")
SHA = "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88"
API = "http://mlflow.lg-registry.svc.cluster.local:5000"


def request(path, data):
    req = urllib.request.Request(
        API + "/api/2.0/mlflow/" + path,
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


def run(stage):
    rows = read_dataset(DATASET, SHA)
    if stage == "preprocess":
        (ROOT / "input.json").write_text(
            json.dumps({"sha256": SHA, "rows": len(rows), "schema": SCHEMA})
        )
    elif stage == "train":
        run_experiment(
            42,
            ROOT / "model",
            dataset=DATASET,
            expected_sha256=SHA,
            dvc_identity=Path("/input/training.jsonl.dvc").read_text(),
        )
    elif stage == "evaluate":
        payload = load_artifact(ROOT / "model", trusted=True)
        validation = [r for r in rows if r["split"] == "validation"]
        result = metrics(
            [r["label"] for r in validation],
            probabilities(payload["models"]["logistic"], matrix(validation, SCHEMA)),
            payload["thresholds"]["logistic"],
        )
        (ROOT / "evaluation.json").write_text(json.dumps(result))
    elif stage == "register":
        experiment = request(
            "experiments/create", {"name": "hera-" + ROOT.name + "-" + sys.argv[2]}
        )["experiment_id"]
        info = request(
            "runs/create",
            {
                "experiment_id": experiment,
                "tags": [
                    {"key": "dataset_sha256", "value": SHA},
                    {"key": "workflow", "value": sys.argv[2]},
                    {"key": "provenance", "value": "synthetic educational training"},
                ],
            },
        )["run"]["info"]
        metadata = json.loads((ROOT / "model/metadata.json").read_text())
        request(
            "runs/log-parameter",
            {
                "run_id": info["run_id"],
                "key": "model_sha256",
                "value": metadata["model_sha256"],
            },
        )
        evaluation = json.loads((ROOT / "evaluation.json").read_text())
        for key, value in evaluation.items():
            if isinstance(value, (int, float)):
                request(
                    "runs/log-metric",
                    {
                        "run_id": info["run_id"],
                        "key": key,
                        "value": value,
                        "timestamp": 0,
                        "step": 0,
                    },
                )
        for path in list((ROOT / "model").iterdir()) + [
            ROOT / "input.json",
            ROOT / "evaluation.json",
        ]:
            if not path.is_file():
                continue
            target = (
                info["artifact_uri"].removeprefix("mlflow-artifacts:/").lstrip("/")
                + "/"
                + path.name
            )
            req = urllib.request.Request(
                API + "/api/2.0/mlflow-artifacts/artifacts/" + target,
                data=path.read_bytes(),
                method="PUT",
            )
            with urllib.request.urlopen(req, timeout=30) as response:
                assert response.status == 200
        name = "liquiditygraph-hera-" + sys.argv[2]
        request("registered-models/create", {"name": name})
        version = request(
            "model-versions/create",
            {"name": name, "source": info["artifact_uri"], "run_id": info["run_id"]},
        )
        request("runs/update", {"run_id": info["run_id"], "status": "FINISHED"})
        (ROOT / "registration.json").write_text(
            json.dumps(
                {
                    "run": info,
                    "version": version,
                    "dataset_sha256": SHA,
                    "model_sha256": metadata["model_sha256"],
                    "metrics": evaluation,
                }
            )
        )
    else:
        raise ValueError(stage)
    print(json.dumps({"stage": stage, "dataset_sha256": SHA, "status": "complete"}))


if __name__ == "__main__":
    run(sys.argv[1])
