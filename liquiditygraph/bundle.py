"""Explicit MLflow-to-image preparation; bundled runtime requires no registry."""

import argparse
import hashlib
import ipaddress
import json
import math
import os
import shutil
import tempfile
import urllib.parse
import urllib.request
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


def _release_fetch(url, limit):
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            raise ValueError("release retrieval redirects are prohibited")

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(url, timeout=30) as response:
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError("release artifact exceeds size limit")
    return data


def prepare_release(registry, approval, output, name, version):
    """Read an owner-pinned registry version through an existing private forward."""
    parsed = urllib.parse.urlsplit(registry)
    try:
        private = ipaddress.ip_address(parsed.hostname or "").is_loopback
    except ValueError:
        private = False
    if (
        parsed.scheme != "http"
        or not private
        or parsed.username
        or parsed.password
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("release retrieval requires a credential-free loopback URL")
    output = Path(output)
    approval = json.loads(Path(approval).read_text())
    source = approval["registry"]
    serving = approval["serving"]
    if (
        output.exists()
        or not str(version).isdigit()
        or int(version) < 1
        or name != source["name"]
        or str(version) != source["version"]
        or serving["name"]
        not in {"liquiditygraph-logistic", "liquiditygraph-histogram"}
        or not serving["version"].isdigit()
        or int(serving["version"]) < 1
        or approval["format"] != 1
    ):
        raise ValueError(
            "explicit approved registry version and unused output required"
        )

    def api(path, query):
        return json.loads(
            _release_fetch(
                registry
                + "/api/2.0/mlflow/"
                + path
                + "?"
                + urllib.parse.urlencode(query),
                1024 * 1024,
            )
        )

    def registered():
        record = api("model-versions/get", {"name": name, "version": str(version)})[
            "model_version"
        ]
        if (
            record["name"] != name
            or str(record["version"]) != str(version)
            or record["run_id"] != source["run_id"]
            or record["source"] != source["artifact_uri"]
            or record["status"] != "READY"
        ):
            raise ValueError("approved registry identity mismatch")
        return record

    record = registered()
    run = api("runs/get", {"run_id": record["run_id"]})["run"]
    info = run["info"]
    expected_uri = (
        f"mlflow-artifacts:/{info['experiment_id']}/{source['run_id']}/artifacts"
    )
    tags = {x["key"]: x["value"] for x in run["data"]["tags"]}
    params = {x["key"]: x["value"] for x in run["data"]["params"]}
    if (
        info["run_id"] != source["run_id"]
        or info["status"] != "FINISHED"
        or info["artifact_uri"] != expected_uri
        or record["source"] != expected_uri
        or tags.get("dataset_sha256") != approval["dataset"]["sha256"]
        or tags.get("workflow") != approval["workflow"]
        or params.get("model_sha256") != approval["model_sha256"]
    ):
        raise ValueError("registered run or dataset lineage mismatch")
    artifact_path = expected_uri.removeprefix("mlflow-artifacts:/")
    base = registry + "/api/2.0/mlflow-artifacts/artifacts/" + artifact_path + "/"
    files = {
        filename: _release_fetch(base + filename, limit)
        for filename, limit in [
            ("metadata.json", 64 * 1024),
            ("model.pkl", 1024 * 1024),
        ]
    }
    for filename, key in [
        ("metadata.json", "metadata_sha256"),
        ("model.pkl", "model_sha256"),
    ]:
        if hashlib.sha256(files[filename]).hexdigest() != approval[key]:
            raise ValueError("approved artifact checksum mismatch")
    report = json.loads(files["metadata.json"])
    model_type = serving["name"].removeprefix("liquiditygraph-")
    schema_hash = hashlib.sha256(
        json.dumps(SCHEMA, separators=(",", ":")).encode()
    ).hexdigest()
    threshold = approval["threshold"]
    if (
        report["schema"] != SCHEMA
        or schema_hash != approval["schema_sha256"]
        or report["consumed_dataset"] != approval["dataset"]
        or report["dataset_sha256"] != approval["logical_dataset_sha256"]
        or report["model_sha256"] != approval["model_sha256"]
        or isinstance(threshold, bool)
        or not math.isfinite(threshold)
        or not 0 <= threshold <= 1
        or report["models"][model_type]["threshold"] != threshold
    ):
        raise ValueError("approved schema, lineage or threshold mismatch")
    # Recheck registration after downloads; aliases and cached committed bytes are never used.
    registered()
    identity = {
        "model": serving["name"],
        "version": serving["version"],
        "run_id": source["run_id"],
        "experiment_id": info["experiment_id"],
        "sha256": approval["model_sha256"],
        "metadata_sha256": approval["metadata_sha256"],
        "dataset": approval["dataset"],
        "source_registry": source,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=output.parent, prefix="verified-release-"
    ) as temp:
        root = Path(temp)
        for filename, data in files.items():
            (root / filename).write_bytes(data)
        (root / "bundle.json").write_text(json.dumps(identity, sort_keys=True) + "\n")
        payload, _, _ = load_bundle(root)
        if (
            payload["schema"] != SCHEMA
            or payload["thresholds"][model_type] != threshold
        ):
            raise ValueError("approved model payload mismatch")
        shutil.copytree(root, output)
    return identity


def _verify_prepared_release(bundle, approval, name, version):
    bundle = Path(bundle)
    approval = json.loads(Path(approval).read_text())
    source = approval["registry"]
    serving = approval["serving"]
    if (
        not bundle.is_dir()
        or bundle.is_symlink()
        or {path.name for path in bundle.iterdir()}
        != {"bundle.json", "metadata.json", "model.pkl"}
        or any(
            not (bundle / filename).is_file() or (bundle / filename).is_symlink()
            for filename in ("bundle.json", "metadata.json", "model.pkl")
        )
        or approval["format"] != 1
        or approval["authorization"] not in {"build-trial", "release"}
        or name != source["name"]
        or str(version) != source["version"]
        or not str(version).isdigit()
        or str(version) == "0"
        or serving["name"]
        not in {"liquiditygraph-logistic", "liquiditygraph-histogram"}
        or not serving["version"].isdigit()
        or int(serving["version"]) < 1
    ):
        raise ValueError("explicit approved prepared bundle required")

    identity = json.loads((bundle / "bundle.json").read_text())
    metadata_bytes = (bundle / "metadata.json").read_bytes()
    model_bytes = (bundle / "model.pkl").read_bytes()
    metadata_sha256 = hashlib.sha256(metadata_bytes).hexdigest()
    model_sha256 = hashlib.sha256(model_bytes).hexdigest()
    report = json.loads(metadata_bytes)
    model_type = serving["name"].removeprefix("liquiditygraph-")
    schema_sha256 = hashlib.sha256(
        json.dumps(SCHEMA, separators=(",", ":")).encode()
    ).hexdigest()
    threshold = approval["threshold"]
    artifact_parts = (
        source["artifact_uri"].removeprefix("mlflow-artifacts:/").split("/")
    )
    expected_experiment = artifact_parts[0] if len(artifact_parts) == 3 else ""
    expected = {
        "model": serving["name"],
        "version": serving["version"],
        "run_id": source["run_id"],
        "experiment_id": expected_experiment,
        "sha256": approval["model_sha256"],
        "metadata_sha256": approval["metadata_sha256"],
        "dataset": approval["dataset"],
        "source_registry": source,
    }
    if (
        metadata_sha256 != approval["metadata_sha256"]
        or model_sha256 != approval["model_sha256"]
        or identity != expected
        or schema_sha256 != approval["schema_sha256"]
        or report["schema"] != SCHEMA
        or report["consumed_dataset"] != approval["dataset"]
        or report["dataset_sha256"] != approval["logical_dataset_sha256"]
        or report["model_sha256"] != approval["model_sha256"]
        or isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not math.isfinite(threshold)
        or not 0 <= threshold <= 1
        or report["models"][model_type]["threshold"] != threshold
        or expected_experiment == ""
        or artifact_parts[1] != source["run_id"]
        or artifact_parts[2:] != ["artifacts"]
    ):
        raise ValueError("prepared bundle checksum, identity or lineage mismatch")
    payload, _, _ = load_bundle(bundle)
    if payload["schema"] != SCHEMA or payload["thresholds"][model_type] != threshold:
        raise ValueError("prepared model payload mismatch")
    return identity


def stage_release_bundle(bundle, approval, output, name, version):
    """Verify an owner-prepared bundle, then stage only its pinned bytes for build."""
    bundle = Path(bundle)
    output = Path(output)
    if os.path.lexists(output) or output.resolve().is_relative_to(bundle.resolve()):
        raise ValueError("unused output outside the prepared bundle required")
    identity = _verify_prepared_release(bundle, approval, name, version)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=output.parent, prefix="staged-release-"
    ) as temp:
        staged = Path(temp) / "model"
        shutil.copytree(bundle, staged, symlinks=True)
        if _verify_prepared_release(staged, approval, name, version) != identity:
            raise ValueError("prepared bundle changed while staging")
        os.replace(staged, output)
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
    for key in ("registry", "name", "version", "output", "bundle"):
        parser.add_argument("--" + key)
    parser.add_argument("--approval")
    args = parser.parse_args()
    if args.bundle:
        if not all((args.approval, args.name, args.version, args.output)):
            parser.error(
                "--bundle requires --approval, --name, --version, and --output"
            )
        result = stage_release_bundle(
            args.bundle, args.approval, args.output, args.name, args.version
        )
    elif (
        args.registry and args.approval and all((args.name, args.version, args.output))
    ):
        result = prepare_release(
            args.registry, args.approval, args.output, args.name, args.version
        )
    elif all((args.registry, args.name, args.version, args.output)):
        result = prepare(args.registry, args.name, args.version, args.output)
    else:
        parser.error("provide either a prepared --bundle or complete registry inputs")
    print(json.dumps(result))
