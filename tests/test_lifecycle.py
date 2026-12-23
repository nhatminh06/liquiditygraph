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
