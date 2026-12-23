"""Local SQLite registry and trusted exact-version artifact retrieval."""

import json
import subprocess
from pathlib import Path

from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from .ml import load_artifact


def client(root):
    if str(root).startswith("http://127.0.0.1:"):
        return MlflowClient(tracking_uri=str(root))
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    return MlflowClient(tracking_uri=f"sqlite:///{root / 'tracking.db'}")


def track(model, root):
    model = Path(model).resolve()
    payload = load_artifact(model, trusted=True)
    report = json.loads((model / "metadata.json").read_text())
    api = client(root)
    experiment = api.get_experiment_by_name("liquiditygraph")
    eid = (
        experiment.experiment_id
        if experiment
        else api.create_experiment(
            "liquiditygraph",
            artifact_location=None
            if str(root).startswith("http://")
            else (Path(root).resolve() / "artifacts").as_uri(),
        )
    )
    versions = {}
    for name, result in report["models"].items():
        run = api.create_run(
            eid,
            tags={
                "model_type": name,
                "dataset_sha256": report["dataset_sha256"],
                "artifact_sha256": report["model_sha256"],
                "provenance": "synthetic",
            },
        )
        rid = run.info.run_id
        git_commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip()
        api.set_tag(rid, "git_commit", git_commit)
        if "consumed_dataset" in report:
            api.set_tag(
                rid,
                "consumed_dataset",
                json.dumps(report["consumed_dataset"], sort_keys=True),
            )
        api.log_param(rid, "feature_schema", json.dumps(payload["schema"]))
        api.log_param(rid, "model_parameters", str(payload["models"][name]))
        api.log_param(rid, "seed", payload["seed"])
        api.log_param(rid, "threshold", result["threshold"])
        api.log_param(
            rid, "configuration", json.dumps(report["configuration"], sort_keys=True)
        )
        for key, value in result["test"].items():
            if isinstance(value, (float, int)):
                api.log_metric(rid, key, value)
        api.log_artifact(rid, str(model / "metadata.json"), "model")
        api.log_artifact(rid, str(model / "model.pkl"), "model")
        if name in ("logistic", "histogram"):
            registered = f"liquiditygraph-{name}"
            try:
                api.create_registered_model(registered)
            except MlflowException as exc:
                if exc.error_code != "RESOURCE_ALREADY_EXISTS":
                    raise
            version = api.create_model_version(
                registered,
                f"runs:/{rid}/model",
                run_id=rid,
                tags={"model_sha256": report["model_sha256"], "status": "candidate"},
            )
            versions[name] = version.version
        api.set_terminated(rid)
    return {"experiment_id": eid, "versions": versions}


def retrieve(root, version, name, destination):
    """Caller trusts this local registry; verify the recorded digest before loading."""
    api = client(root)
    record = api.get_model_version(name, str(version))
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    downloaded = Path(api.download_artifacts(record.run_id, "model", str(destination)))
    metadata = json.loads((downloaded / "metadata.json").read_text())
    if metadata["model_sha256"] != record.tags["model_sha256"]:
        raise ValueError("registry artifact identity mismatch")
    payload = load_artifact(downloaded, trusted=True)
    if payload["schema"] != metadata["schema"]:
        raise ValueError("registry feature schema mismatch")
    return downloaded


def execute_notebooks():
    import nbformat
    from nbclient import NotebookClient

    for path in sorted(Path("notebooks").glob("*.ipynb")):
        notebook = nbformat.read(path, as_version=4)
        NotebookClient(
            notebook,
            timeout=300,
            kernel_name="python3",
            resources={"metadata": {"path": str(Path.cwd())}},
        ).execute()
        print(f"{path.name}: PASS")


def promote(root, identity, model_directory, dataset=None):
    """Explicit local approval action: validation F1 selects qualified candidate."""
    import numpy as np

    from .evaluation import metrics
    from .ml import build_dataset, matrix, probabilities, read_dataset

    model_directory = Path(model_directory)
    payload = load_artifact(model_directory, trusted=True)
    report = json.loads((model_directory / "metadata.json").read_text())
    if "consumed_dataset" in report and dataset is None:
        raise ValueError(
            "promotion requires explicit validation rows for consumed datasets"
        )
    config = report["configuration"]
    rows = [
        r
        for r in (
            read_dataset(dataset, report["consumed_dataset"]["sha256"])
            if dataset is not None
            else build_dataset(
                payload["seed"], config["runs_per_scenario"], config["points"]
            )
        )
        if r["split"] == "validation"
    ]
    x = matrix(rows, payload["schema"])
    labels = np.array([r["label"] for r in rows])
    scores = {
        name: metrics(
            labels,
            probabilities(payload["models"][name], x),
            payload["thresholds"][name],
        )["f1"]
        for name in identity["versions"]
    }
    winner = max(scores, key=scores.get)
    api = client(root)
    for name, version in identity["versions"].items():
        alias = "champion" if name == winner else "challenger"
        api.set_registered_model_alias(f"liquiditygraph-{name}", alias, version)
        api.set_model_version_tag(
            f"liquiditygraph-{name}",
            version,
            "promotion_reason",
            f"explicit local approval; validation F1={scores[name]}",
        )
    return {"champion": winner, "validation_f1": scores}
