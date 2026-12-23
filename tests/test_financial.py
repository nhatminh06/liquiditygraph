import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from liquiditygraph.finance import Institution, Transaction, settle
from liquiditygraph.generator import Config, export, generate, validate_dataset

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def test_contracts_and_settlement():
    banks = {
        "a": Institution("a", "bank", 100, "USD"),
        "b": Institution("b", "bank", 50, "USD"),
    }
    event = Transaction(
        "e1", 1, NOW, "a", "b", 80, "USD", "payment", "pending", "normal"
    )
    balances = {k: v.initial_liquidity for k, v in banks.items()}
    assert settle(event, banks, balances).outcome == "settled"
    assert balances == {"a": 20, "b": 130}
    assert settle(event, banks, balances).outcome == "rejected_insufficient_liquidity"
    assert sum(balances.values()) == 150
    with pytest.raises(ValueError):
        Institution("a", "bank", -1, "USD")
    with pytest.raises(ValueError):
        Institution("a", "bank", 1, "EUR")
    with pytest.raises(ValueError):
        Transaction("e", 1, NOW, "a", "b", 0, "USD", "payment", "pending", "normal")
    with pytest.raises(ValueError):
        settle(
            Transaction(
                "e", 1, NOW, "a", "z", 1, "USD", "payment", "pending", "normal"
            ),
            banks,
            balances,
        )


def test_generation_and_manifest(tmp_path: Path):
    config = Config(3, 100, 42, "normal", NOW, 1, 1000, 100)
    a = tmp_path / "a.jsonl"
    b = tmp_path / "b.jsonl"
    first = export(config, a)
    export(config, b)
    assert a.read_bytes() == b.read_bytes()
    assert first["events"] == 100
    assert first["settled"] + first["rejected"] == 100
    assert len({json.loads(x)["event_id"] for x in a.read_text().splitlines()}) == 100
    assert validate_dataset(a)["events"] == 100
    assert json.loads((tmp_path / "a.jsonl.manifest.json").read_text()) == first
    assert first["size_bytes"] == a.stat().st_size
    assert first["final_total_liquidity"] == first["initial_total_liquidity"]
    assert sum(1 for _ in generate(config)) == 100
    with pytest.raises(ValueError):
        Config(0, 1, 1, "normal", NOW, 1, 100, 10)
    with pytest.raises(ValueError):
        Config(2, 1, 1, "bad", NOW, 1, 100, 10)
    a.write_text('{"invalid": true}\n')
    with pytest.raises(ValueError):
        validate_dataset(a)


def test_stress_behavior():
    base = {
        "institutions": 4,
        "transactions": 300,
        "seed": 7,
        "start": NOW,
        "frequency_seconds": 1,
        "initial_liquidity": 1000,
        "max_amount": 100,
    }
    normal = list(generate(Config(scenario="normal", **base)))
    pressure = list(generate(Config(scenario="pressure", **base)))
    elevated = list(generate(Config(scenario="elevated", **base)))
    assert sum(e.sender == "institution-000" for e in pressure) > sum(
        e.sender == "institution-000" for e in normal
    )
    assert elevated[-1].timestamp < normal[-1].timestamp
    assert all(
        e.outcome in {"settled", "rejected_insufficient_liquidity"} for e in elevated
    )


def test_cli(tmp_path: Path):
    import os
    import subprocess
    import sys

    output = tmp_path / "cli.jsonl"
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
    command = [sys.executable, "-m", "liquiditygraph"]
    result = subprocess.run(
        command
        + [
            "generate",
            "--institutions",
            "2",
            "--transactions",
            "5",
            "--output",
            str(output),
        ],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    result = subprocess.run(
        command + ["validate", "--input", str(output)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode == 0 and json.loads(result.stdout)["events"] == 5
    result = subprocess.run(
        command + ["generate", "--institutions", "0", "--output", str(output)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode != 0 and "invalid" in result.stderr


def test_cli_in_process(tmp_path: Path, monkeypatch, capsys):
    import sys

    from liquiditygraph.__main__ import main

    output = tmp_path / "direct.jsonl"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "liquiditygraph",
            "generate",
            "--institutions",
            "2",
            "--transactions",
            "3",
            "--output",
            str(output),
        ],
    )
    assert main() == 0
    assert json.loads(capsys.readouterr().out)["events"] == 3
    monkeypatch.setattr(
        sys, "argv", ["liquiditygraph", "validate", "--input", str(output)]
    )
    assert main() == 0
    monkeypatch.setattr(
        sys,
        "argv",
        ["liquiditygraph", "generate", "--institutions", "0", "--output", str(output)],
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2


def test_replay_corruption(tmp_path):
    config = Config(3, 20, 1, "normal", NOW, 10, 1000, 100)
    path = tmp_path / "events.jsonl"
    manifest = export(config, path)
    manifest["sha256"] = "bad"
    Path(str(path) + ".manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="manifest"):
        validate_dataset(path)
    export(config, path)
    records = path.read_text().splitlines()
    record = json.loads(records[0])
    record["outcome"] = "rejected_insufficient_liquidity"
    records[0] = json.dumps(record)
    path.write_text("\n".join(records) + "\n")
    with pytest.raises(ValueError, match="outcome"):
        validate_dataset(path)


def test_features_ignore_future():
    from datetime import timedelta

    from liquiditygraph.features import features

    events = list(generate(Config(3, 20, 1, "normal", NOW, 10, 1000, 100)))
    initial = {f"institution-{i:03d}": 1000 for i in range(3)}
    point = NOW + timedelta(seconds=60)
    assert features(events, initial, point) == features(events[:7], initial, point)
    rows = features(events, initial, point)
    assert sum(row["available_liquidity"] for row in rows) == 3000
    assert rows[0]["60"]["transaction_count"] <= 6


def test_labels_and_source():
    from datetime import timedelta

    from liquiditygraph.features import training_rows
    from liquiditygraph.sources import parse_fred_csv

    events = list(generate(Config(3, 200, 1, "pressure", NOW, 10, 100, 100)))
    initial = {f"institution-{i:03d}": 100 for i in range(3)}
    rows = list(training_rows(events, initial, [NOW, NOW + timedelta(seconds=1900)]))
    assert len(rows) == 3
    assert rows == list(training_rows(events, initial, [NOW]))
    assert all(row["label"] in (0, 1) for row in rows)
    parsed = list(
        parse_fred_csv(
            "observation_date,TEST\n2020-01-01,.\n2020-02-01,1.2\n",
            "TEST",
            NOW,
            "index",
        )
    )
    assert parsed[0]["value"] is None and parsed[1]["value"] == "1.2"
    assert parsed[1]["available_at"] is None
    assert parsed[1]["provenance"] == "parser_fixture"
