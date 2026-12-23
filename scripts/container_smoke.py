"""Bounded HTTP inference parity gate for an already-running local container."""

import json
import time
from pathlib import Path

import httpx
import numpy as np
from threadpoolctl import threadpool_limits

from liquiditygraph.ml import SCHEMA, load_artifact, matrix, probabilities, read_dataset

rows = read_dataset(
    "data/training.jsonl",
    "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88",
)
x = matrix(rows[:16])
payload = load_artifact(".build/model", trusted=True)
identity = json.loads(Path(".build/model/bundle.json").read_text())
name = identity["model"].removeprefix("liquiditygraph-")
with threadpool_limits(limits=1):
    expected = probabilities(payload["models"][name], x)
features = [dict(zip(SCHEMA, row.tolist(), strict=True)) for row in x]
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
    for size in (1, 16):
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
