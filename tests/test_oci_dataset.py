from datetime import UTC, datetime

import pytest

from liquiditygraph.generator import Config, export, generate
from scripts import oci_dataset
from scripts.oci_dataset import write_partition


def test_partitioned_stream_matches_existing_deterministic_export(tmp_path):
    config = Config(5, 8, 42, "normal", datetime(2026, 1, 1, tzinfo=UTC), 1, 1000, 100)
    expected = tmp_path / "expected.jsonl"
    export(config, expected)
    events = iter(generate(config))
    first = tmp_path / "part-000000.jsonl"
    first_part = write_partition(events, 0, 1, first)
    second = tmp_path / "part-000001.jsonl"
    second_part = write_partition(events, first_part["records"], 1, second)
    rows = first.read_bytes() + second.read_bytes()
    assert rows == expected.read_bytes()[: len(rows)]
    assert first_part["first_event_id"] == "event-000000000000"
    assert second_part["first_event_id"] == f"event-{first_part['records']:012d}"
    assert first_part["sha256"] != second_part["sha256"]


def test_partition_rejects_unexpected_generator_identity(tmp_path):
    config = Config(5, 1, 42, "normal", datetime(2026, 1, 1, tzinfo=UTC), 1, 1000, 100)
    with pytest.raises(ValueError, match="identity sequence"):
        write_partition(iter(generate(config)), 1, 1, tmp_path / "part.jsonl")


def test_inventory_reads_objectstorage_cli_objects_shape(monkeypatch):
    monkeypatch.setattr(
        oci_dataset,
        "_run_oci",
        lambda args: {"objects": [{"name": "prefix/part", "size": 17}]},
    )
    assert oci_dataset._inventory("namespace", "bucket", "prefix/") == {
        "prefix/part": 17
    }
