"""Incremental deterministic synthetic transactions and JSONL validation."""

import hashlib
import json
import random
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path

from .finance import Institution, Transaction, settle


@dataclass(frozen=True)
class Config:
    institutions: int
    transactions: int
    seed: int
    scenario: str
    start: datetime
    frequency_seconds: int
    initial_liquidity: int
    max_amount: int

    def __post_init__(self):
        if (
            self.institutions < 2
            or self.transactions < 0
            or self.scenario not in {"normal", "pressure", "elevated"}
            or self.start.tzinfo is None
            or self.start.utcoffset() is None
            or self.frequency_seconds <= 0
            or self.initial_liquidity < 0
            or self.max_amount <= 0
        ):
            raise ValueError("invalid generator configuration")


def generate(config: Config):
    """Yield events without retaining prior events."""
    rng = random.Random(config.seed)
    institutions = {
        f"institution-{i:03d}": Institution(
            f"institution-{i:03d}", "bank", config.initial_liquidity, "USD"
        )
        for i in range(config.institutions)
    }
    ids = tuple(institutions)
    balances = {key: value.initial_liquidity for key, value in institutions.items()}
    for index in range(config.transactions):
        sender = (
            ids[0]
            if config.scenario == "pressure" and rng.random() < 0.8
            else rng.choice(ids)
        )
        receiver = rng.choice([item for item in ids if item != sender])
        interval = (
            config.frequency_seconds
            if config.scenario != "elevated"
            else config.frequency_seconds / 5
        )
        event = Transaction(
            f"event-{index:012d}",
            1,
            config.start + timedelta(seconds=index * interval),
            sender,
            receiver,
            rng.randint(1, config.max_amount),
            "USD",
            "payment",
            "pending",
            config.scenario,
        )
        yield settle(event, institutions, balances)


def export(config: Config, output: Path) -> dict:
    output.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    count = settled = size = 0
    balances = {
        f"institution-{i:03d}": config.initial_liquidity
        for i in range(config.institutions)
    }
    with output.open("wb") as stream:
        for event in generate(config):
            if event.outcome == "settled":
                balances[event.sender] -= event.amount
                balances[event.receiver] += event.amount
            record = asdict(event)
            record["timestamp"] = event.timestamp.isoformat()
            line = (
                json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
            ).encode()
            stream.write(line)
            digest.update(line)
            size += len(line)
            count += 1
            settled += event.outcome == "settled"
    manifest = {
        "schema_version": 1,
        "config": {**asdict(config), "start": config.start.isoformat()},
        "seed": config.seed,
        "events": count,
        "settled": settled,
        "rejected": count - settled,
        "size_bytes": size,
        "sha256": digest.hexdigest(),
        "provenance": "synthetic",
        "initial_total_liquidity": config.institutions * config.initial_liquidity,
        "final_total_liquidity": sum(balances.values()),
        "final_balances": balances,
    }
    Path(str(output) + ".manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, indent=2) + "\n"
    )
    return manifest


def validate_dataset(path: Path) -> dict:
    manifest_path = Path(str(path) + ".manifest.json")
    manifest = json.loads(manifest_path.read_text())
    config = manifest["config"]
    balances = {
        f"institution-{i:03d}": config["initial_liquidity"]
        for i in range(config["institutions"])
    }
    total = sum(balances.values())
    previous = None
    count = settled = 0
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for number, line in enumerate(stream, 1):
            try:
                data = json.loads(line)
                data["timestamp"] = datetime.fromisoformat(data["timestamp"])
                event = Transaction(**data)
                if (
                    event.outcome == "pending"
                    or event.event_id != f"event-{number - 1:012d}"
                ):
                    raise ValueError("duplicate or pending event")
            except (ValueError, TypeError, KeyError) as exc:
                raise ValueError(f"invalid event at line {number}: {exc}") from exc
            if event.sender not in balances or event.receiver not in balances:
                raise ValueError("unknown institution")
            if type(event.amount) is not int or (
                previous is not None and event.timestamp < previous
            ):
                raise ValueError("invalid amount or order")
            previous = event.timestamp
            expected = (
                "settled"
                if balances[event.sender] >= event.amount
                else "rejected_insufficient_liquidity"
            )
            if event.outcome != expected:
                raise ValueError("incorrect settlement outcome")
            if expected == "settled":
                balances[event.sender] -= event.amount
                balances[event.receiver] += event.amount
            if min(balances.values()) < 0 or sum(balances.values()) != total:
                raise ValueError("accounting invariant violation")
            digest.update(line)
            size += len(line)
            count += 1
            settled += event.outcome == "settled"
    if balances != manifest.get("final_balances") or total != manifest.get(
        "final_total_liquidity"
    ):
        raise ValueError("final balance mismatch")
    result = {
        "events": count,
        "settled": settled,
        "rejected": count - settled,
        "size_bytes": size,
        "sha256": digest.hexdigest(),
    }
    manifest_path = Path(str(path) + ".manifest.json")
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        if any(manifest.get(key) != value for key, value in result.items()):
            raise ValueError("manifest mismatch")
    return result
