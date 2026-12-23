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
