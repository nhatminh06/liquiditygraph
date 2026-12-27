"""Bounded HTTP inference parity gate for an already-running local container."""

import json
import os
import time
from pathlib import Path

import httpx
import numpy as np
from threadpoolctl import threadpool_limits

from liquiditygraph.ml import SCHEMA, load_artifact, matrix, probabilities, read_dataset

bundle = Path(os.environ.get("LG_SMOKE_BUNDLE", ".build/model"))
approval_path = os.environ.get("LG_SMOKE_APPROVAL")
approval = json.loads(Path(approval_path).read_text()) if approval_path else None
if approval:
    features = [r["features"] for r in approval["parity"]]
    if len(features) != 5 or any(set(row) != set(SCHEMA) for row in features):
        raise ValueError("five approved feature vectors required")
    x = np.array([[row[key] for key in SCHEMA] for row in features])
else:
    rows = read_dataset(
        "data/training.jsonl",
        "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88",
    )
    x = matrix(rows[:16])
    features = [dict(zip(SCHEMA, row.tolist(), strict=True)) for row in x]
payload = load_artifact(bundle, trusted=True)
identity = json.loads((bundle / "bundle.json").read_text())
name = identity["model"].removeprefix("liquiditygraph-")
with threadpool_limits(limits=1):
    expected = probabilities(payload["models"][name], x)
if approval:
    assert np.allclose(
        expected, [r["probability"] for r in approval["parity"]], atol=1e-12, rtol=0
    )
with httpx.Client(base_url="http://127.0.0.1:18085", timeout=10) as client:
    for _ in range(60):
        try:
            if client.get("/readyz").status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(0.25)
    else:
        raise RuntimeError("container did not become ready")
    metadata = client.get("/v1/model").json()
    assert metadata["version"] == identity["version"]
    assert metadata["model"] == identity["model"]
    assert metadata["features"] == SCHEMA
    assert metadata["dataset_sha256"] == identity["dataset"]["sha256"]
    assert metadata["threshold"] == payload["thresholds"][name]
    for size in (1, len(features)):
        response = client.post(
            "/v1/predict/batch", json={"schema_version": 1, "rows": features[:size]}
        )
        response.raise_for_status()
        assert np.allclose(
            [r["probability"] for r in response.json()["predictions"]],
            expected[:size],
            atol=1e-14,
            rtol=0,
        )
        assert [r["predicted_stress"] for r in response.json()["predictions"]] == [
            bool(p >= payload["thresholds"][name]) for p in expected[:size]
        ]
    assert (
        client.post(
            "/v1/predict", json={"schema_version": 1, "features": {}}
        ).status_code
        == 422
    )
    assert "lg_predictions_total" in client.get("/metrics").text
print(
    "Container readiness, immutable version, inference parity, validation and metrics PASS"
)
