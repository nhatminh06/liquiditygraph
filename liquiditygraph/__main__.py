"""Command line entry point for synthetic data generation and validation."""

import argparse
import json
from datetime import datetime
from pathlib import Path

from .generator import Config, export, validate_dataset


def main() -> int:
    parser = argparse.ArgumentParser(prog="liquiditygraph")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("generate")
    create.add_argument("--institutions", type=int, default=20)
    create.add_argument("--transactions", type=int, default=1000)
    create.add_argument("--seed", type=int, default=42)
    create.add_argument(
        "--scenario", choices=["normal", "pressure", "elevated"], default="normal"
    )
    create.add_argument("--start", default="2026-01-01T00:00:00+00:00")
    create.add_argument("--frequency-seconds", type=int, default=10)
    create.add_argument("--initial-liquidity", type=int, default=100000)
    create.add_argument("--max-amount", type=int, default=1000)
    create.add_argument("--output", type=Path, required=True)
    check = commands.add_parser("validate")
    check.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "generate":
            config = Config(
                args.institutions,
                args.transactions,
                args.seed,
                args.scenario,
                datetime.fromisoformat(args.start),
                args.frequency_seconds,
                args.initial_liquidity,
                args.max_amount,
            )
            result = export(config, args.output)
        else:
            result = validate_dataset(args.input)
    except (ValueError, OSError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
