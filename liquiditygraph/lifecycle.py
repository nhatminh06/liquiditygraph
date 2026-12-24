"""Local SQLite registry and trusted exact-version artifact retrieval."""

import json
import re
import subprocess
from pathlib import Path

from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from .ml import load_artifact


def client(root):
    if str(root).startswith(("http://127.0.0.1:", "https://")):
        return MlflowClient(tracking_uri=str(root))
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    return MlflowClient(tracking_uri=f"sqlite:///{root / 'tracking.db'}")


def track(model, root, idempotency_key=None):
    if idempotency_key is not None and not re.fullmatch(
        r"[a-f0-9]{64}", idempotency_key
    ):
        raise ValueError("invalid workflow identity")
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
            if str(root).startswith(("http://", "https://"))
            else (Path(root).resolve() / "artifacts").as_uri(),
        )
    )
    versions = {}
    for name, result in report["models"].items():
        tags = {
            "model_type": name,
            "dataset_sha256": report["dataset_sha256"],
            "artifact_sha256": report["model_sha256"],
            "provenance": "synthetic",
        }
        existing = []
        if idempotency_key:
            tags["workflow_key"] = idempotency_key
            existing = api.search_runs(
                [eid],
                filter_string=f"tags.workflow_key = '{idempotency_key}' AND tags.model_type = '{name}'",
                max_results=2,
            )
        if len(existing) > 1 or (
            existing and any(existing[0].data.tags.get(k) != v for k, v in tags.items())
        ):
            raise ValueError("workflow registration conflict")
        run = existing[0] if existing else api.create_run(eid, tags=tags)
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
            found = (
                api.search_model_versions(
                    f"name = '{registered}' AND run_id = '{rid}'", max_results=2
                )
                if idempotency_key
                else []
            )
            if len(found) > 1 or (
                found and found[0].tags.get("model_sha256") != report["model_sha256"]
            ):
                raise ValueError("workflow model-version conflict")
            version = (
                found[0]
                if found
                else api.create_model_version(
                    registered,
                    f"runs:/{rid}/model",
                    run_id=rid,
                    tags={
                        "model_sha256": report["model_sha256"],
                        "status": "candidate",
                    },
                )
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

    if set(identity.get("versions", {})) != {"logistic", "histogram"}:
        raise ValueError("promotion requires two qualified model versions")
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
        record = api.get_model_version(f"liquiditygraph-{name}", str(version))
        if (
            record.tags.get("status") != "candidate"
            or record.tags.get("model_sha256") != report["model_sha256"]
        ):
            raise ValueError("unqualified promotion request")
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


def notebook_experiment(root):
    """Create or verify the shared, trusted local notebook experiment manifest."""
    import hashlib

    import numpy as np

    from .ml import SCHEMA, matrix, probabilities, read_dataset, run_experiment

    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    manifest_path = root / "experiment.json"
    pointer = Path("data/training.jsonl.dvc").read_text()
    expected = "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88"
    dataset = root / "training.jsonl"
    if not manifest_path.exists():
        import os

        subprocess.run(
            [".venv/bin/dvc", "get", ".", "data/training.jsonl", "-o", str(dataset)],
            check=True,
            env={**os.environ, "DVC_SITE_CACHE_DIR": str(root / "dvc-site")},
        )
        run_experiment(
            42,
            root / "model",
            dataset=dataset,
            expected_sha256=expected,
            dvc_identity=pointer,
        )
        identity = track(root / "model", root / "registry")
        selection = promote(
            root / "registry", identity, root / "model", dataset=dataset
        )
        manifest = {
            **identity,
            "selection": selection,
            "dataset_sha256": expected,
            "dvc_identity": pointer,
        }
        manifest_path.write_text(json.dumps(manifest, sort_keys=True))
    manifest = json.loads(manifest_path.read_text())
    if manifest["dataset_sha256"] != expected or manifest["dvc_identity"] != pointer:
        raise ValueError("shared experiment dataset mismatch")
    rows = read_dataset(dataset, expected)
    report = json.loads((root / "model" / "metadata.json").read_text())
    if report.get("consumed_dataset") != {"sha256": expected, "dvc_identity": pointer}:
        raise ValueError("shared model lineage mismatch")
    original = load_artifact(root / "model", trusted=True)
    test = [r for r in rows if r["split"] == "test"]
    x = matrix(test, SCHEMA)
    api = client(root / "registry")
    for name, version in manifest["versions"].items():
        record = api.get_model_version("liquiditygraph-" + name, str(version))
        run = api.get_run(record.run_id)
        if run.info.experiment_id != manifest[
            "experiment_id"
        ] or expected not in run.data.tags.get("consumed_dataset", ""):
            raise ValueError("registry lineage mismatch")
        restored = retrieve(
            root / "registry",
            version,
            "liquiditygraph-" + name,
            root / ("retrieved-" + name),
        )
        loaded = load_artifact(restored, trusted=True)
        reference = probabilities(original["models"][name], x)
        if not np.array_equal(reference, probabilities(loaded["models"][name], x)):
            raise ValueError("retrieved prediction mismatch")
        if (
            hashlib.sha256((restored / "model.pkl").read_bytes()).hexdigest()
            != report["model_sha256"]
        ):
            raise ValueError("shared artifact mismatch")
    return root, manifest, rows, report
