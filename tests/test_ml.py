import pytest

from liquiditygraph.evaluation import metrics
from liquiditygraph.ml import build_dataset, load_artifact, matrix, run_experiment


def test_metrics_oracle():
    result = metrics([0, 0, 1, 1], [0, 0, 1, 1], 0.5)
    assert result["brier"] == 0 and result["average_precision"] == 1
    assert result["confusion_matrix"] == [[2, 0], [0, 2]]
    assert metrics([0, 0], [0.1, 0.2], 0.5)["roc_auc"] is None


def test_dataset_and_artifact(tmp_path):
    rows = build_dataset(42, runs_per_scenario=3, points=4)
    assert rows == build_dataset(42, runs_per_scenario=3, points=4)
    groups = {
        split: {r["run_id"] for r in rows if r["split"] == split}
        for split in ("train", "validation", "test")
    }
    assert not groups["train"] & groups["test"]
    assert not groups["train"] & groups["validation"]
    matrix(rows)
    with pytest.raises(ValueError):
        matrix([{**rows[0], "available_liquidity": float("nan")}])
    report = run_experiment(42, tmp_path, runs_per_scenario=3, points=4)
    assert set(report["models"]) == {
        "prevalence",
        "persistence",
        "logistic",
        "histogram",
    }
    with pytest.raises(ValueError):
        load_artifact(tmp_path)
    assert load_artifact(tmp_path, trusted=True)["seed"] == 42
    with (tmp_path / "model.pkl").open("ab") as stream:
        stream.write(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        load_artifact(tmp_path, trusted=True)


def test_repeated_fit_and_evaluation(tmp_path):
    import numpy as np

    from liquiditygraph.ml import evaluate

    first = run_experiment(7, tmp_path / "a", runs_per_scenario=3, points=4)
    second = run_experiment(7, tmp_path / "b", runs_per_scenario=3, points=4)
    assert first["dataset_sha256"] == second["dataset_sha256"]
    assert first["model_sha256"] == second["model_sha256"]
    assert evaluate(tmp_path / "a", trusted=True) == {
        name: value["test"] for name, value in first["models"].items()
    }
    rows = build_dataset(7, runs_per_scenario=3, points=4)
    artifact = load_artifact(tmp_path / "a", trusted=True)
    train = matrix([r for r in rows if r["split"] == "train"])
    assert np.allclose(
        artifact["models"]["logistic"].steps[0][1].mean_, train.mean(axis=0)
    )
    with pytest.raises(ValueError):
        matrix(rows, schema=["wrong"])
    with pytest.raises(ValueError):
        matrix([{}])
    with pytest.raises(ValueError):
        metrics([0, 1], [float("nan"), 0.5], 0.5)
    assert metrics([], [], 0.5) == {"rows": 0}
