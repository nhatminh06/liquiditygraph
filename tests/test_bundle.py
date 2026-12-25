import hashlib
import json

import pytest

from liquiditygraph.bundle import load_bundle, prepare
from liquiditygraph.lifecycle import track
from liquiditygraph.ml import build_dataset, run_experiment


def test_bundle(tmp_path):
    bundle = tmp_path / "bundle"
    rows = build_dataset(42, runs_per_scenario=3, points=4)
    data = tmp_path / "rows.jsonl"
    data.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))
    run_experiment(
        42,
        tmp_path / "training",
        runs_per_scenario=3,
        points=4,
        dataset=data,
        expected_sha256=hashlib.sha256(data.read_bytes()).hexdigest(),
        dvc_identity="isolated-bundle-test",
    )
    identity = track(tmp_path / "training", tmp_path / "registry")
    prepare(tmp_path / "registry", "liquiditygraph-logistic", "1", bundle)
    payload, metadata, identity = load_bundle(bundle)
    assert identity["version"] == "1" and payload["schema"] == metadata["schema"]
    with (bundle / "model.pkl").open("ab") as stream:
        stream.write(b"bad")
    with pytest.raises(ValueError):
        load_bundle(bundle)
