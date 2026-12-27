from liquiditygraph import project_name


def test_project_name() -> None:
    assert project_name() == "liquiditygraph"


def test_release_smoke_uses_approved_vectors_without_training_dataset(
    tmp_path, monkeypatch
):
    import json
    import runpy
    from pathlib import Path

    import httpx

    from liquiditygraph.ml import SCHEMA, load_artifact, probabilities

    root = Path.cwd()
    bundle = root / "artifacts/release/liquiditygraph-logistic-v1"
    approval = root / ".github/release-model-v1.0.1.json"
    payload = load_artifact(bundle, trusted=True)
    identity = json.loads((bundle / "bundle.json").read_text())
    requests = []

    class Client:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def get(self, path):
            if path == "/v1/model":
                data = {
                    "model": identity["model"],
                    "version": identity["version"],
                    "features": SCHEMA,
                    "threshold": payload["thresholds"]["logistic"],
                    "dataset_sha256": identity["dataset"]["sha256"],
                }
                return httpx.Response(200, json=data)
            return httpx.Response(200, text="lg_predictions_total")

        def post(self, path, json):
            if "rows" not in json:
                return httpx.Response(422)
            rows = json["rows"]
            requests.append(rows)
            values = probabilities(
                payload["models"]["logistic"], [[r[k] for k in SCHEMA] for r in rows]
            )
            return httpx.Response(
                200,
                request=httpx.Request("POST", "http://127.0.0.1"),
                json={
                    "predictions": [
                        {"probability": float(p), "predicted_stress": bool(p >= 0.2)}
                        for p in values
                    ]
                },
            )

    monkeypatch.setattr(httpx, "Client", Client)
    monkeypatch.setenv("LG_SMOKE_BUNDLE", str(bundle))
    monkeypatch.setenv("LG_SMOKE_APPROVAL", str(approval))
    monkeypatch.chdir(tmp_path)
    runpy.run_module("scripts.container_smoke", run_name="__main__")
    expected = [r["features"] for r in json.loads(approval.read_text())["parity"]]
    assert requests == [expected[:1], expected]
