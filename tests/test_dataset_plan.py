import pytest

from scripts.dataset_plan import plan, single_copy_plan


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


def test_one_copy_plan_preserves_reserve_without_generating():
    gib = 1024**3
    result = single_copy_plan(
        100 * gib, 256, 1_000_000, 2 * gib, gib, 30 * gib, 138 * gib
    )
    assert result["fits"] is True
    assert result["physical_free_required_bytes"] == 133 * gib
    assert result["remaining_after_plan_bytes"] == 5 * gib
    assert result["partitions"] == 420
    assert result["generation_enabled"] is False
    assert "no retained full raw copy" in result["assumptions"]


def test_one_copy_plan_blocks_when_reserve_would_be_breached():
    gib = 1024**3
    result = single_copy_plan(
        100 * gib, 256, 1_000_000, 2 * gib, gib, 30 * gib, 132 * gib
    )
    assert result["fits"] is False
    assert result["remaining_after_plan_bytes"] == -gib
