"""Opt-in real LocalExecutor qualification; no task-state manipulation."""

import contextlib
import hashlib
import json
import os
import secrets
import signal
import socket
import sqlite3
import subprocess
import tarfile
import threading
import time
import tomllib
import uuid
from datetime import UTC, datetime
from pathlib import Path

import psutil
import pytest

ROOT = Path.cwd()
AIRFLOW = ROOT / ".build/airflow-venv/bin/airflow"


def until(fn, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.2)
    raise TimeoutError("scheduler qualification deadline")


def security_gate():
    for filename in (
        "m33-airflow-lock-scan.json",
        "m33-airflow-installed-scan.json",
        "m33-python-sanitized-scan.json",
    ):
        scan = json.loads((ROOT / ".build" / filename).read_text())
        assert (
            datetime.now(UTC) - datetime.fromisoformat(scan["CreatedAt"])
        ).total_seconds() < 86400
        assert all(not r.get("Vulnerabilities") for r in scan.get("Results", []))
        if "python-sanitized" not in filename:
            assert scan["Results"] and all(r.get("Packages") for r in scan["Results"])
    for database in ("db", "java-db"):
        metadata = json.loads(
            (ROOT / ".build/trivy" / database / "metadata.json").read_text()
        )
        assert datetime.now(UTC) < datetime.fromisoformat(metadata["NextUpdate"])
    assert (ROOT / ".build/m33-airflow-installed-sbom.json").is_file()
    lock = tomllib.loads((ROOT / "orchestration/uv.lock").read_text())
    expected = {
        (p["name"].lower().replace("_", "-"), p["version"])
        for p in lock["package"]
        if p["name"] != "liquiditygraph-orchestration"
    }
    installed = json.loads(
        (ROOT / ".build/m33-airflow-installed-scan.json").read_text()
    )
    actual = {
        (p["Name"].lower().replace("_", "-"), p["Version"])
        for r in installed["Results"]
        for p in r["Packages"]
    }
    assert expected == actual
    base = ROOT / ".build/python-3.13.18"
    identity = json.loads((base / "identity.json").read_text())
    archive = base / identity["name"]
    assert (
        hashlib.sha256(archive.read_bytes()).hexdigest()
        == "611aa9224aa2888f72cb561e68938a16fd6fdfef92a2bbdaee439adf54b61dca"
    )
    removed = (
        "python/lib/python3.13/site-packages/pip",
        "python/lib/python3.13/site-packages/pip-26.3.1.dist-info",
        "python/lib/python3.13/ensurepip",
    )
    assert all(not (base / p).exists() for p in removed)
    with tarfile.open(archive) as source:
        for member in source:
            if (
                member.isfile()
                and not member.name.endswith(".pyc")
                and not any(
                    member.name == p or member.name.startswith(p + "/") for p in removed
                )
            ):
                assert (
                    hashlib.sha256((base / member.name).read_bytes()).digest()
                    == hashlib.sha256(source.extractfile(member).read()).digest()
                ), member.name


class Runtime:
    def __init__(self):
        security_gate()
        self.home = ROOT / ".build" / ("m33-" + uuid.uuid4().hex[:8])
        self.home.mkdir(mode=0o700)
        self.procs = {}
        self.peak = 0
        self.stopping = threading.Event()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        password = self.home / "passwords.json"
        password.write_text(json.dumps({"lgadmin": secrets.token_urlsafe(32)}))
        password.chmod(0o600)
        self.env = {
            **os.environ,
            "AIRFLOW_HOME": str(self.home),
            "PYTHONPYCACHEPREFIX": str(self.home / "pycache"),
            "LG_PROJECT_ROOT": str(ROOT),
            "AIRFLOW__CORE__DAGS_FOLDER": str(ROOT / "orchestration/dags"),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
            "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
            "AIRFLOW__CORE__PARALLELISM": "1",
            "AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG": "1",
            "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "lgadmin:admin",
            "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE": str(password),
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{self.home / 'airflow.db'}",
            "AIRFLOW__API__HOST": "127.0.0.1",
            "AIRFLOW__API__PORT": str(self.port),
            "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_urlsafe(48),
            "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"http://127.0.0.1:{self.port}/execution/",
            "AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC": "1",
            "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_SEC": "1",
            "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT": "10",
            "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT_DETECTION_INTERVAL": "1",
            "AIRFLOW__SCHEDULER__ORPHANED_TASKS_CHECK_INTERVAL": "1",
            "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "2",
            "AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL": "2",
            "AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES": "1",
            "OMP_NUM_THREADS": "1",
            "OPENBLAS_NUM_THREADS": "1",
        }
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        while not self.stopping.wait(0.1):
            processes = {}
            for process in list(self.procs.values()):
                try:
                    parent = psutil.Process(process.pid)
                    for child in [parent, *parent.children(recursive=True)]:
                        processes[child.pid] = child
                except psutil.Error:
                    pass
            memory = 0
            for process in processes.values():
                with contextlib.suppress(psutil.Error):
                    memory += process.memory_info().rss
            self.peak = max(self.peak, memory)
            if memory > 3 * 1024**3:
                self.stopping.set()
                for process in list(self.procs.values()):
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGTERM)

    def cli(self, *args):
        with (self.home / "cli.log").open("a") as log:
            subprocess.run(
                [str(AIRFLOW), *args],
                env=self.env,
                stdout=log,
                stderr=log,
                check=True,
                timeout=90,
            )

    def query(self, sql, args=()):
        with contextlib.closing(
            sqlite3.connect(f"file:{self.home / 'airflow.db'}?mode=ro", uri=True)
        ) as db:
            return db.execute(sql, args).fetchall()

    def start(self, component):
        args = (
            [
                "api-server",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--workers",
                "1",
            ]
            if component == "api"
            else [component]
        )
        with (self.home / (component + ".log")).open("a") as log:
            self.procs[component] = subprocess.Popen(
                [str(AIRFLOW), *args],
                env=self.env,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )

    def stop(self, component, hard=False):
        process = self.procs.pop(component)
        if hard:
            with contextlib.suppress(psutil.Error):
                for child in psutil.Process(process.pid).children(recursive=True):
                    with contextlib.suppress(psutil.Error):
                        child.kill()
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL if hard else signal.SIGTERM)
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)

    def close(self):
        for component in list(self.procs):
            self.stop(component)
        self.stopping.set()
        self.thread.join(timeout=3)
        (self.home / "passwords.json").unlink(missing_ok=True)

    def trigger(self, kind, run, conf=None, logical=None):
        args = [
            "dags",
            "trigger",
            "liquiditygraph_" + kind,
            "-r",
            run,
            "-c",
            json.dumps(conf or {}),
        ]
        if logical:
            args += ["-l", logical]
        self.cli(*args)

    def tasks(self, kind, run):
        return self.query(
            "SELECT task_id,state,try_number FROM task_instance WHERE dag_id=? AND run_id=? ORDER BY task_id",
            ("liquiditygraph_" + kind, run),
        )

    def finished(self, kind, run):
        rows = self.query(
            "SELECT state FROM dag_run WHERE dag_id=? AND run_id=?",
            ("liquiditygraph_" + kind, run),
        )
        return rows and rows[0][0] in {"success", "failed"}


@pytest.mark.skipif(
    os.environ.get("LG_TEST_AIRFLOW") != "1",
    reason="opt-in Airflow LocalExecutor profile",
)
def test_scheduler_lifecycles():
    from liquiditygraph.workflows import execute

    scan = json.loads((ROOT / ".build/m33-airflow-lock-scan.json").read_text())
    assert (
        datetime.now(UTC) - datetime.fromisoformat(scan["CreatedAt"])
    ).total_seconds() < 86400
    assert scan["Results"] and all(
        not x.get("Vulnerabilities") for x in scan["Results"]
    )
    assert (ROOT / ".build/m33-airflow-lock-sbom.json").is_file()
    runtime = Runtime()
    evidence = {"home": str(runtime.home)}
    try:
        began = time.monotonic()
        runtime.cli("db", "migrate")
        for component in ("api", "dag-processor", "scheduler"):
            runtime.start(component)
        until(
            lambda: runtime.query(
                "SELECT id FROM job WHERE job_type='SchedulerJob' AND state='running'"
            )
        )
        evidence["startup_seconds"] = time.monotonic() - began
        until(
            lambda: (
                len(
                    runtime.query(
                        "SELECT dag_id FROM dag WHERE dag_id LIKE 'liquiditygraph_%'"
                    )
                )
                == 3
            )
        )
        evidence["discovery_seconds"] = time.monotonic() - began
        for kind in ("dataset", "model", "stream"):
            runtime.cli("dags", "unpause", "liquiditygraph_" + kind)
        for kind in ("dataset", "model"):
            began = time.monotonic()
            runtime.trigger(kind, "qualified-first")
            until(lambda kind=kind: runtime.finished(kind, "qualified-first"))
            assert all(
                state == "success"
                for _, state, _ in runtime.tasks(kind, "qualified-first")
            ), runtime.tasks(kind, "qualified-first")
            evidence[kind + "_seconds"] = time.monotonic() - began
            runtime.trigger(kind, "qualified-repeat", logical="2026-01-02T00:00:00Z")
            until(lambda kind=kind: runtime.finished(kind, "qualified-repeat"))
            assert all(
                state == "success"
                for _, state, _ in runtime.tasks(kind, "qualified-repeat")
            )
        runtime.trigger("dataset", "permanent-failure", {"transactions": 0})
        until(lambda: runtime.finished("dataset", "permanent-failure"))
        failure = runtime.tasks("dataset", "permanent-failure")
        assert ("generate", "failed", 2) in failure
        assert sum(state == "upstream_failed" for _, state, _ in failure) == 3
        evidence["failure"] = failure
        # A real permission failure, repaired between attempts; no task-state writes.
        root = execute("dataset", "generate", {"seed": 43}, ROOT / ".build/workflows")
        lock = root / "task.lock"
        lock.chmod(0o400)
        began = time.monotonic()
        try:
            runtime.trigger("dataset", "transient-permission", {"seed": 43})
            until(
                lambda: any(
                    t == "generate" and s == "failed"
                    for t, s, _ in runtime.tasks("dataset", "transient-permission")
                )
            )
        finally:
            lock.chmod(0o600)
        until(lambda: runtime.finished("dataset", "transient-permission"))
        assert ("generate", "success", 2) in runtime.tasks(
            "dataset", "transient-permission"
        )
        evidence["retry_seconds"] = time.monotonic() - began
        # Kill actual running work, then let Airflow detect and retry its orphan.
        history = runtime.query("SELECT dag_id,run_id,state FROM dag_run ORDER BY id")
        runtime.trigger("dataset", "restart-recovery", {"seed": 44})
        until(
            lambda: any(
                t == "generate" and state == "running"
                for t, state, _ in runtime.tasks("dataset", "restart-recovery")
            )
        )
        runtime.stop("scheduler", hard=True)
        began = time.monotonic()
        runtime.start("scheduler")
        until(lambda: runtime.finished("dataset", "restart-recovery"))
        latest = runtime.query(
            "SELECT task_id,state,try_number FROM task_instance WHERE run_id='restart-recovery' AND working_set=1"
        )
        assert len(latest) == 4 and all(s == "success" for _, s, _ in latest), latest
        assert ("generate", "success", 2) in latest
        assert set(history) <= set(
            runtime.query("SELECT dag_id,run_id,state FROM dag_run")
        )
        evidence["restart_recovery_seconds"] = time.monotonic() - began
        evidence["history"] = runtime.query(
            "SELECT dag_id,run_id,state FROM dag_run ORDER BY id"
        )
        evidence["tasks"] = runtime.query(
            "SELECT dag_id,run_id,task_id,state,try_number,queued_dttm,start_date,end_date FROM task_instance ORDER BY dag_id,run_id,task_id"
        )
        evidence["peak_rss_bytes"] = runtime.peak
        assert runtime.peak < 3 * 1024**3
    finally:
        runtime.close()
        evidence["metadata_bytes"] = sum(
            p.stat().st_size for p in runtime.home.rglob("*") if p.is_file()
        )
        (ROOT / ".build/m33-runtime-evidence.json").write_text(
            json.dumps(evidence, indent=2, default=str) + "\n"
        )


def qualify_stream(profile):
    """Called only inside the existing qualified, isolated Kafka/Flink/Redis test."""
    path = ROOT / ".build/airflow-stream.json"
    runtime = Runtime()
    created = False
    began = time.monotonic()
    try:
        with os.fdopen(
            os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
        ) as f:
            created = True
            json.dump(profile, f)
        runtime.cli("db", "migrate")
        for component in ("api", "dag-processor", "scheduler"):
            runtime.start(component)
        until(
            lambda: runtime.query(
                "SELECT dag_id FROM dag WHERE dag_id='liquiditygraph_stream'"
            )
        )
        runtime.cli("dags", "unpause", "liquiditygraph_stream")
        run_id = "qualified-stream-" + runtime.home.name
        runtime.trigger("stream", run_id)
        until(lambda: runtime.finished("stream", run_id))
        tasks = runtime.tasks("stream", run_id)
        assert len(tasks) == 4 and all(s == "success" for _, s, _ in tasks), tasks
        result = {
            "tasks": tasks,
            "elapsed_seconds": time.monotonic() - began,
            "peak_airflow_rss_bytes": runtime.peak,
            "home": str(runtime.home),
        }
        (ROOT / ".build/m33-stream-evidence.json").write_text(
            json.dumps(result, indent=2) + "\n"
        )
        return result
    finally:
        runtime.close()
        if created:
            path.unlink()
