"""Bounded orchestration contracts reuse real financial and lifecycle code."""

import json
from pathlib import Path

import pytest

from liquiditygraph.workflows import execute


def test_dataset_workflow_retries_and_integrity(tmp_path):
    conf = {"transactions": 1000, "seed": 42}
    root = None
    for stage in ("generate", "validate", "features", "qualify"):
        root = execute("dataset", stage, conf, tmp_path)
    report = json.loads((root / "qualified.json").read_text())
    assert report["partitions"] == {"train": 20, "validation": 20, "test": 20}
    assert report["provenance"] == "synthetic"
    before = {p.name: p.read_bytes() for p in root.iterdir() if p.is_file()}
    for stage in ("generate", "validate", "features", "qualify"):
        assert execute("dataset", stage, conf, tmp_path) == root
    assert before == {p.name: p.read_bytes() for p in root.iterdir() if p.is_file()}
    (root / "transactions-0.jsonl").write_text("corrupt")
    with pytest.raises((ValueError, KeyError)):
        execute("dataset", "validate", conf, tmp_path)


@pytest.mark.parametrize(
    "conf", [{"transactions": 0}, {"seed": True}, {"path": "/tmp"}]
)
def test_invalid_workflow_configuration(tmp_path, conf):
    with pytest.raises(ValueError):
        execute("dataset", "generate", conf, tmp_path)
    assert not list(tmp_path.iterdir())


def test_model_workflow_is_candidate_only_and_idempotent(tmp_path, monkeypatch):
    import subprocess
    import sys

    from liquiditygraph.ml import build_dataset

    # A real isolated DVC repository keeps this test independent of local caches.
    repository = tmp_path / "repository"
    repository.mkdir()
    monkeypatch.chdir(repository)
    Path("data").mkdir()
    Path("data/training.jsonl").write_text(
        "".join(json.dumps(r, sort_keys=True) + "\n" for r in build_dataset(42))
    )
    for command in (
        ["git", "init", "-q"],
        [sys.executable, "-m", "dvc", "init", "-q"],
        [sys.executable, "-m", "dvc", "add", "data/training.jsonl", "-q"],
        ["git", "add", "."],
        [
            "git",
            "-c",
            "user.name=Workflow fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
    ):
        subprocess.run(command, check=True, capture_output=True)

    for stage in ("restore", "validate", "train", "register"):
        root = execute("model", stage, {}, tmp_path)
    report = json.loads((root / "evaluation.json").read_text())
    assert report["dataset_sha256"] == report["consumed_dataset"]["sha256"]
    assert set(report["validation"]) == {"logistic", "histogram"}
    assert report["versions"] == {"logistic": 1, "histogram": 1}
    from liquiditygraph.lifecycle import client

    api = client(root / "registry")
    for name in report["versions"]:
        assert not api.get_registered_model("liquiditygraph-" + name).aliases
    for stage in ("restore", "validate", "train", "register"):
        execute("model", stage, {}, tmp_path)
    assert json.loads((root / "evaluation.json").read_text()) == report
    for name in report["versions"]:
        assert len(api.search_model_versions(f"name = 'liquiditygraph-{name}'")) == 1
    (root / "model" / "model.pkl").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        execute("model", "register", {}, tmp_path)


@pytest.mark.skipif(
    not Path(".build/airflow-venv/bin/python").exists(),
    reason="isolated Airflow profile not synchronized",
)
def test_dags_are_bounded_and_do_not_interpolate_shell():
    import os
    import subprocess

    script = """
import importlib.util, json
s=importlib.util.spec_from_file_location('lg_dags','orchestration/dags/liquiditygraph.py')
m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
dags=[v for v in vars(m).values() if isinstance(v,m.DAG)]
assert len(dags)==3
for d in dags:
 assert d.schedule is None and not d.catchup and d.max_active_runs==1
 tasks=d.tasks
 assert len(tasks)==4
 for i,t in enumerate(tasks):
  assert t.retries==1 and t.execution_timeout.total_seconds()==180
  assert not t.do_xcom_push and '{{' not in t.bash_command
  assert t.upstream_task_ids == (set() if i==0 else {tasks[i-1].task_id})
print(json.dumps([d.dag_id for d in dags]))
"""
    result = subprocess.run(
        [str(Path.cwd() / ".build/airflow-venv/bin/python"), "-c", script],
        env={
            **os.environ,
            "AIRFLOW_HOME": str(Path(".build/airflow-import").resolve()),
        },
        text=True,
        capture_output=True,
        check=True,
    )
    assert len(json.loads(result.stdout.splitlines()[-1])) == 3


def test_finite_stream_contract_and_rejection(tmp_path, monkeypatch):
    import contextlib
    from datetime import datetime
    from types import SimpleNamespace

    import confluent_kafka
    import confluent_kafka.admin

    from liquiditygraph import events, online
    from liquiditygraph.features import features
    from liquiditygraph.ml import SCHEMA

    monkeypatch.chdir(tmp_path)
    Path(".build").mkdir()
    profile = Path(".build/airflow-stream.json")
    with pytest.raises(ValueError, match="private"):
        execute("stream", "readiness", {}, tmp_path / "artifacts")
    profile.write_text(
        json.dumps(
            {
                "bootstrap": "127.0.0.1:1",
                "connection": {"host": "127.0.0.1"},
                "api_url": "http://127.0.0.1:2",
                "source": "input",
                "features_topic": "output",
                "group": "bounded",
            }
        )
    )
    profile.chmod(0o600)
    monkeypatch.setattr(
        "liquiditygraph.bundle.load_bundle",
        lambda path: (
            {"models": {"logistic": object()}},
            {},
            {"model": "logistic", "version": "1"},
        ),
    )
    monkeypatch.setattr("liquiditygraph.ml.probabilities", lambda model, rows: [0.5])
    published = []
    monkeypatch.setattr(
        events,
        "publish",
        lambda producer, topic, records, simulation, timeout: published.extend(records),
    )
    monkeypatch.setattr(confluent_kafka, "Producer", lambda config: object())
    monkeypatch.setattr(
        confluent_kafka.admin,
        "AdminClient",
        lambda config: SimpleNamespace(
            list_topics=lambda timeout: SimpleNamespace(
                topics={"input": 1, "output": 1}
            )
        ),
    )
    monkeypatch.setattr(online, "connect", lambda **kwargs: object())
    corrupt = []

    class Store:
        def __init__(self, *args):
            self.client = SimpleNamespace(ping=lambda: True)

        def close(self):
            pass

        def get(self, bank):
            point = datetime.fromisoformat(
                json.loads(
                    next(
                        (tmp_path / "artifacts/stream").glob("*/stream-plan.json")
                    ).read_text()
                )["point"]
            )
            rows = features(
                published, {f"institution-{i:03d}": 1000 for i in range(5)}, point
            )
            row = next(r for r in rows if r["institution_id"] == bank)
            values = {
                name: (
                    row[name]
                    if "." not in name
                    else row[name.split(".")[0]][name.split(".")[1]]
                )
                for name in SCHEMA
            }
            if corrupt:
                values["available_liquidity"] += 1
            return {
                "features": values,
                "feature_timestamp": point.isoformat(),
                "feature_id": bank,
            }

    monkeypatch.setattr(online, "FeatureStore", Store)
    monkeypatch.setattr(online, "materialize", lambda *args, **kwargs: {"received": 5})
    monkeypatch.setattr(
        confluent_kafka,
        "Consumer",
        lambda config: SimpleNamespace(
            get_watermark_offsets=lambda *a, **kw: (0, 42),
            committed=lambda *a, **kw: [SimpleNamespace(offset=42)],
            close=lambda: None,
        ),
    )

    def response(request, timeout):
        body = json.loads(request.data) if request.data else {}
        result = {
            "probability": 0.5,
            "model": "logistic",
            "version": "1",
            "feature_id": body.get("institution_id"),
        }
        import io

        return contextlib.closing(io.BytesIO(json.dumps(result).encode()))

    monkeypatch.setattr("urllib.request.urlopen", response)
    for stage in ("readiness", "publish", "verify", "report"):
        root = execute("stream", stage, {}, tmp_path / "artifacts")
    assert json.loads((root / "stream-verification.json").read_text())["lag"] == 0
    corrupt.append(True)
    with pytest.raises(ValueError, match="parity"):
        execute("stream", "verify", {}, tmp_path / "artifacts")
    profile.chmod(0o644)
    with pytest.raises(ValueError, match="private"):
        execute("stream", "readiness", {}, tmp_path / "artifacts")


def test_generation_recovers_before_commit_marker(tmp_path, monkeypatch):
    from liquiditygraph import workflows

    original = workflows.export
    interrupted = []

    def interrupt(*args):
        result = original(*args)
        if not interrupted:
            interrupted.append(True)
            raise RuntimeError("interrupted write")
        return result

    monkeypatch.setattr(workflows, "export", interrupt)
    with pytest.raises(RuntimeError, match="interrupted"):
        execute("dataset", "generate", {}, tmp_path)
    for stage in ("generate", "validate", "features", "qualify"):
        root = execute("dataset", stage, {}, tmp_path)
    assert (root / "generated.json").is_file() and (root / "qualified.json").is_file()
