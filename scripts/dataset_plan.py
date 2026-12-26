"""Plan deterministic partitioned synthetic JSONL output without generating it."""

import argparse
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

from liquiditygraph.generator import Config


def plan(target_bytes: int, row_bytes: int, partition_rows: int, output: Path):
    if min(target_bytes, row_bytes, partition_rows) < 1:
        raise ValueError("sizes and partition_rows must be positive")
    rows = (target_bytes + row_bytes - 1) // row_bytes
    partitions = (rows + partition_rows - 1) // partition_rows
    estimated = rows * row_bytes
    free = shutil.disk_usage(output.parent if output.parent.exists() else ".").free
    config = Config(
        institutions=100,
        transactions=rows,
        seed=20261225,
        scenario="normal",
        start=datetime(2026, 1, 1, tzinfo=UTC),
        frequency_seconds=1,
        initial_liquidity=10**15,
        max_amount=10**9,
    )
    return {
        "format": "synthetic-jsonl-v1",
        "target_bytes": target_bytes,
        "estimated_bytes": estimated,
        "estimated_row_bytes": row_bytes,
        "rows": rows,
        "partition_rows": partition_rows,
        "partitions": partitions,
        "seed": config.seed,
        "temporary_space_required_bytes": estimated,
        "physical_storage_budget_bytes": {
            "retained_raw_jsonl": estimated,
            "initial_delta_data": estimated,
            "retained_previous_delta_version": estimated,
            "processing_scratch": estimated,
            "transaction_logs_and_manifests": max(1024**3, estimated // 100),
            "protected_free_reserve": 30 * 1024**3,
        },
        "physical_free_required_bytes": 4 * estimated
        + max(1024**3, estimated // 100)
        + 30 * 1024**3,
        "compression_assumption": "none; replace only with measured physical bytes",
        "available_local_space_bytes": free,
        "generation_enabled": False,
    }


def single_copy_plan(
    target_bytes: int,
    row_bytes: int,
    partition_rows: int,
    scratch_bytes: int,
    metadata_bytes: int,
    reserve_bytes: int,
    available_bytes: int,
):
    """Budget a partitioned, one-copy output path without generating data."""
    if (
        min(
            target_bytes,
            row_bytes,
            partition_rows,
            scratch_bytes,
            metadata_bytes,
            reserve_bytes,
            available_bytes,
        )
        < 1
    ):
        raise ValueError("storage inputs must be positive")
    rows = (target_bytes + row_bytes - 1) // row_bytes
    partitions = (rows + partition_rows - 1) // partition_rows
    required = target_bytes + scratch_bytes + metadata_bytes + reserve_bytes
    return {
        "strategy": "one final physical dataset; partitioned generation and incremental writes",
        "target_bytes": target_bytes,
        "estimated_row_bytes": row_bytes,
        "rows": rows,
        "partition_rows": partition_rows,
        "partitions": partitions,
        "physical_storage_budget_bytes": {
            "final_dataset": target_bytes,
            "bounded_scratch": scratch_bytes,
            "metadata_and_transaction_log_cap": metadata_bytes,
            "protected_free_reserve": reserve_bytes,
        },
        "physical_free_required_bytes": required,
        "available_bytes": available_bytes,
        "remaining_after_plan_bytes": available_bytes - required,
        "fits": available_bytes >= required,
        "generation_enabled": False,
        "assumptions": [
            "no retained full raw copy",
            "no retained previous full table version",
            "no full-size temporary copy",
            "final physical bytes must be measured and stop at target plus reserve",
        ],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-gib", type=float, required=True)
    parser.add_argument("--row-bytes", type=int, default=256)
    parser.add_argument("--partition-rows", type=int, default=1_000_000)
    parser.add_argument("--output", type=Path, default=Path("."))
    args = parser.parse_args()
    print(
        json.dumps(
            plan(
                int(args.target_gib * 1024**3),
                args.row_bytes,
                args.partition_rows,
                args.output,
            ),
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
