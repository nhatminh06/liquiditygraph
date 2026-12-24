import pytest

from liquiditygraph.lifecycle import retrieve, track
from liquiditygraph.ml import load_artifact, run_experiment


def test_registry_roundtrip(tmp_path):
    model = tmp_path / "training"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    identity = track(model, tmp_path / "registry")
    restored = retrieve(
        tmp_path / "registry",
        identity["versions"]["logistic"],
        "liquiditygraph-logistic",
        tmp_path / "restored",
    )
    assert load_artifact(restored, trusted=True)["seed"] == 42


def test_promotion(tmp_path):
    from liquiditygraph.lifecycle import client, promote

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    identity = track(model, tmp_path / "registry")
    result = promote(tmp_path / "registry", identity, model)
    assert result["champion"] in ("logistic", "histogram")
    fresh = client(tmp_path / "registry")
    assert (
        fresh.get_model_version_by_alias(
            "liquiditygraph-" + result["champion"], "champion"
        ).version
        == identity["versions"][result["champion"]]
    )


def test_consumed_dataset(tmp_path):
    import hashlib
    import json

    import pytest

    from liquiditygraph.ml import build_dataset, read_dataset

    path = tmp_path / "rows.jsonl"
    rows = build_dataset(42, runs_per_scenario=3, points=4)
    path.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert read_dataset(path, digest) == rows
    report = run_experiment(
        42,
        tmp_path / "fitted",
        runs_per_scenario=3,
        points=4,
        dataset=path,
        expected_sha256=digest,
        dvc_identity="test-pointer",
    )
    assert report["consumed_dataset"]["sha256"] == digest
    with pytest.raises(ValueError):
        read_dataset(path, "wrong")
    with pytest.raises(FileNotFoundError):
        read_dataset(tmp_path / "absent", digest)


def test_registry_alias_and_missing(tmp_path):
    import pytest
    from mlflow.exceptions import MlflowException

    from liquiditygraph.lifecycle import client

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    identity = track(model, tmp_path / "registry")
    api = client(tmp_path / "registry")
    api.set_registered_model_alias(
        "liquiditygraph-logistic", "champion", identity["versions"]["logistic"]
    )
    api.delete_registered_model_alias("liquiditygraph-logistic", "champion")
    restored = retrieve(
        tmp_path / "registry",
        identity["versions"]["logistic"],
        "liquiditygraph-logistic",
        tmp_path / "download",
    )
    assert load_artifact(restored, trusted=True)["seed"] == 42
    with pytest.raises(MlflowException):
        retrieve(
            tmp_path / "registry", "999", "liquiditygraph-logistic", tmp_path / "bad"
        )
    with pytest.raises(MlflowException):
        retrieve(tmp_path / "registry", "1", "missing", tmp_path / "bad")
    api.set_model_version_tag(
        "liquiditygraph-logistic",
        str(identity["versions"]["logistic"]),
        "model_sha256",
        "wrong",
    )
    with pytest.raises(ValueError, match="identity"):
        retrieve(
            tmp_path / "registry",
            identity["versions"]["logistic"],
            "liquiditygraph-logistic",
            tmp_path / "corrupt",
        )


@pytest.mark.parametrize(
    "field", ["schema", "dataset_sha256", "partitions", "configuration", "model_sha256"]
)
def test_missing_model_metadata_before_deserialization(tmp_path, monkeypatch, field):
    import json
    import pickle

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    path = model / "metadata.json"
    report = json.loads(path.read_text())
    del report[field]
    path.write_text(json.dumps(report))
    monkeypatch.setattr(
        pickle, "loads", lambda _: pytest.fail("unsafe deserialization")
    )
    with pytest.raises(ValueError):
        load_artifact(model, trusted=True)


@pytest.mark.parametrize(
    "mutation", ["schema", "missing_split", "bad_split", "cross_run", "identity"]
)
def test_rejected_dataset_before_fit(tmp_path, monkeypatch, mutation):
    import hashlib
    import json

    from sklearn.linear_model import LogisticRegression

    from liquiditygraph.ml import build_dataset

    rows = build_dataset(42, runs_per_scenario=3, points=4)
    if mutation == "schema":
        del rows[0]["available_liquidity"]
    elif mutation == "missing_split":
        del rows[0]["split"]
    elif mutation == "bad_split":
        rows[0]["split"] = "other"
    elif mutation == "cross_run":
        rows[0]["split"] = "test"
    path = tmp_path / "rows.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(
        LogisticRegression, "fit", lambda *a, **k: pytest.fail("fitting unsafe dataset")
    )
    with pytest.raises(ValueError):
        run_experiment(
            42,
            tmp_path / "out",
            dataset=path,
            expected_sha256="wrong" if mutation == "identity" else digest,
            dvc_identity="pointer",
        )


def test_invalid_promotion_before_alias_change(tmp_path, monkeypatch):
    from mlflow import MlflowClient

    from liquiditygraph.lifecycle import client, promote

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    identity = track(model, tmp_path / "registry")
    api = client(tmp_path / "registry")
    api.set_model_version_tag(
        "liquiditygraph-logistic",
        str(identity["versions"]["logistic"]),
        "status",
        "unqualified",
    )
    monkeypatch.setattr(
        MlflowClient,
        "set_registered_model_alias",
        lambda *a, **k: pytest.fail("unsafe promotion"),
    )
    with pytest.raises(ValueError):
        promote(tmp_path / "registry", identity, model)
    with pytest.raises(ValueError):
        promote(tmp_path / "registry", {"versions": {}}, model)


def test_connected_notebook_manifest(tmp_path, monkeypatch):
    import shutil
    import subprocess
    from pathlib import Path

    from threadpoolctl import threadpool_limits

    from liquiditygraph.lifecycle import notebook_experiment

    original_run = subprocess.run

    def restore(command, **kwargs):
        if command[0] == ".venv/bin/dvc":
            shutil.copyfile("data/training.jsonl", command[-1])
            return subprocess.CompletedProcess(command, 0)
        return original_run(command, **kwargs)

    monkeypatch.setattr("liquiditygraph.lifecycle.subprocess.run", restore)
    with threadpool_limits(limits=1):
        first = notebook_experiment(tmp_path / "shared")
        second = notebook_experiment(tmp_path / "shared")
    assert first[1] == second[1]
    assert first[3]["partitions"] == second[3]["partitions"]
    assert Path(first[0] / "experiment.json").is_file()


@pytest.mark.parametrize("field", ["sha256", "dvc_identity"])
def test_missing_consumed_identity_before_deserialization(tmp_path, monkeypatch, field):
    import json
    import pickle

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    path = model / "metadata.json"
    report = json.loads(path.read_text())
    report["consumed_dataset"] = {"sha256": "verified", "dvc_identity": "pointer"}
    del report["consumed_dataset"][field]
    path.write_text(json.dumps(report))
    monkeypatch.setattr(
        pickle, "loads", lambda _: pytest.fail("unsafe deserialization")
    )
    with pytest.raises(ValueError, match="identity"):
        load_artifact(model, trusted=True)


def test_schema_identity_before_deserialization(tmp_path, monkeypatch):
    import json
    import pickle

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    path = model / "metadata.json"
    report = json.loads(path.read_text())
    report["schema"] = ["unexpected"]
    path.write_text(json.dumps(report))
    monkeypatch.setattr(
        pickle, "loads", lambda _: pytest.fail("unsafe deserialization")
    )
    with pytest.raises(ValueError, match="metadata"):
        load_artifact(model, trusted=True)


def test_dvc_serialization_migrates_without_original_orjson():
    from importlib import metadata

    import meteorjson
    import orjson
    from dvc_data import json_compat
    from sqltrie.serialized import json_dumps, json_loads

    with pytest.raises(metadata.PackageNotFoundError):
        metadata.distribution("orjson")
    assert orjson.dumps is meteorjson.dumps
    assert orjson.loads is meteorjson.loads
    record = {"amount": 9007199254740993, "nested": ["USD", {"a": 2}]}
    assert json_compat.loads(json_compat.dumps(record)) == record
    assert json_loads(json_dumps(record)) == record


def test_tracking_retry_reuses_committed_run_and_version(tmp_path, monkeypatch):
    from mlflow import MlflowClient

    from liquiditygraph.lifecycle import client

    model = tmp_path / "model"
    run_experiment(42, model, runs_per_scenario=3, points=4)
    original = MlflowClient.create_model_version
    interrupted = []

    def lost_ack(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if not interrupted:
            interrupted.append(result.version)
            raise RuntimeError("lost model-version acknowledgement")
        return result

    monkeypatch.setattr(MlflowClient, "create_model_version", lost_ack)
    with pytest.raises(RuntimeError):
        track(model, tmp_path / "registry", idempotency_key="a" * 64)
    first = track(model, tmp_path / "registry", idempotency_key="a" * 64)
    second = track(model, tmp_path / "registry", idempotency_key="a" * 64)
    assert first == second
    api = client(tmp_path / "registry")
    assert len(api.search_runs([first["experiment_id"]])) == 4
    for name, version in first["versions"].items():
        assert len(api.search_model_versions(f"name = 'liquiditygraph-{name}'")) == 1
        assert api.get_registered_model("liquiditygraph-" + name).aliases == {}
        assert str(version) == "1"
