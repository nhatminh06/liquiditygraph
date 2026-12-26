import pytest

from scripts.dataset_plan import plan


def test_partitioned_plan_rounds_up_and_never_generates(tmp_path):
    result = plan(1001, 100, 4, tmp_path / "plan.json")
    assert result["rows"] == 11
    assert result["partitions"] == 3
    assert result["estimated_bytes"] == 1100
    assert result["generation_enabled"] is False
    assert result["available_local_space_bytes"] > 0


def test_plan_rejects_invalid_parameters(tmp_path):
    with pytest.raises(ValueError):
        plan(0, 100, 10, tmp_path / "x")
