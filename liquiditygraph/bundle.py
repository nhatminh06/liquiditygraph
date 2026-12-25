"""Explicit MLflow-to-image preparation; bundled runtime requires no registry."""

import argparse
import hashlib
import json
import shutil
from pathlib import Path

from .ml import SCHEMA, load_artifact


def prepare(registry, name, version, output):
    from .lifecycle import client, retrieve

    if (
        name not in {"liquiditygraph-logistic", "liquiditygraph-histogram"}
        or not str(version).isdigit()
    ):
        raise ValueError("explicit model identity required")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    downloaded = retrieve(registry, str(version), name, output / "retrieved")
    api = client(registry)
    record = api.get_model_version(name, str(version))
    report = json.loads((downloaded / "metadata.json").read_text())
    run = api.get_run(record.run_id)
    if json.loads(run.data.tags.get("consumed_dataset", "null")) != report.get(
        "consumed_dataset"
    ) or not report.get("consumed_dataset"):
        raise ValueError("dataset lineage mismatch")
    for filename in ("model.pkl", "metadata.json"):
        shutil.copyfile(downloaded / filename, output / filename)
    identity = {
        "model": name,
        "version": str(version),
        "run_id": record.run_id,
        "experiment_id": run.info.experiment_id,
        "sha256": report["model_sha256"],
        "metadata_sha256": hashlib.sha256(
            (output / "metadata.json").read_bytes()
        ).hexdigest(),
        "dataset": report["consumed_dataset"],
    }
    (output / "bundle.json").write_text(json.dumps(identity, sort_keys=True) + "\n")
    shutil.rmtree(output / "retrieved")
    load_bundle(output)
    return identity


def load_bundle(path):
    path = Path(path)
    identity = json.loads((path / "bundle.json").read_text())
    if (
        hashlib.sha256((path / "metadata.json").read_bytes()).hexdigest()
        != identity["metadata_sha256"]
    ):
        raise ValueError("bundle metadata checksum mismatch")
    report = json.loads((path / "metadata.json").read_text())
    if (
        report["model_sha256"] != identity["sha256"]
        or report["schema"] != SCHEMA
        or report.get("consumed_dataset") != identity["dataset"]
    ):
        raise ValueError("bundle identity mismatch")
    return load_artifact(path, trusted=True), report, identity


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for key in ("registry", "name", "version", "output"):
        parser.add_argument("--" + key, required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.registry, args.name, args.version, args.output)))
