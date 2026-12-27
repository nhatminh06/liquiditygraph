import json
from pathlib import Path

import pytest

from scripts import hera_training_task as task


def test_preprocessing_records_consumed_dvc_identity(tmp_path, monkeypatch):
    monkeypatch.setattr(task, "ROOT", tmp_path)
    monkeypatch.setattr(task, "DATASET", Path("data/training.jsonl"))
    task.run("preprocess")
    result = json.loads((tmp_path / "input.json").read_text())
    assert result["sha256"] == task.SHA
    assert result["rows"] > 0
    assert result["schema"] == task.SCHEMA


def test_corrupt_dataset_stops_before_producing_artifacts(tmp_path, monkeypatch):
    data = tmp_path / "corrupt.jsonl"
    data.write_text("{}\n")
    monkeypatch.setattr(task, "ROOT", tmp_path)
    monkeypatch.setattr(task, "DATASET", data)
    with pytest.raises(ValueError):
        task.run("preprocess")
    assert not (tmp_path / "input.json").exists()
