"""Bounded, independent Delta persistence qualification on an existing volume."""

import argparse
import json
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake


def verify(path):
    table = DeltaTable(str(path))
    # Arrow 22 threaded scans abort at interpreter shutdown with delta-rs 1.2.1.
    rows = table.to_pyarrow_dataset().to_table(use_threads=False)
    assert rows.num_rows == 10000
    assert rows.schema.field("amount_cents").type == pa.int64()
    assert rows.column("amount_cents").to_pylist() == [
        i % 997 + 1 for i in range(10000)
    ]
    assert sum(rows.column("amount_cents").to_pylist()) == 4975495
    assert table.version() == 0 and len(table.history()) == 1
    return {
        "rows": rows.num_rows,
        "amount_cents": 4975495,
        "version": table.version(),
        "history": table.history(),
        "schema": str(rows.schema),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("write", "read"))
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    if args.action == "write":
        write_deltalake(
            str(args.path),
            pa.table(
                {
                    "event_id": [f"synthetic-{i:05d}" for i in range(10000)],
                    "amount_cents": pa.array(
                        [i % 997 + 1 for i in range(10000)], type=pa.int64()
                    ),
                    "provenance": ["synthetic"] * 10000,
                }
            ),
            mode="error",
        )
    print(json.dumps(verify(args.path), sort_keys=True))
