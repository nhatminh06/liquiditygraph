"""Manual, bounded reference workflows; blocked distributed batch tasks are absent."""

import os
import shlex
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

ROOT = Path(
    os.environ.get("LG_PROJECT_ROOT", Path(__file__).resolve().parents[2])
).resolve()


def workflow(kind, stages):
    dag = DAG(
        "liquiditygraph_" + kind,
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        max_active_tasks=1,
        dagrun_timeout=timedelta(minutes=15),
        tags=["local-reference" if kind != "stream" else "finite-verification"],
    )
    previous = None
    with dag:
        for stage in stages:
            task = BashOperator(
                task_id=stage,
                bash_command=f"exec {shlex.quote(str(ROOT / '.venv/bin/python'))} -m liquiditygraph.workflows {kind} {stage}",
                cwd=str(ROOT),
                env={
                    "PATH": "/usr/bin:/bin",
                    "XDG_CACHE_HOME": str(ROOT / ".build/cache"),
                    "XDG_CONFIG_HOME": str(ROOT / ".build/config"),
                    "OMP_NUM_THREADS": "1",
                    "OPENBLAS_NUM_THREADS": "1",
                    "LG_WORKFLOW_CONF": "{{ dag_run.conf | tojson }}",
                    "LG_WORKFLOW_RUN": "{{ run_id }}",
                },
                append_env=False,
                do_xcom_push=False,
                retries=1,
                retry_delay=timedelta(seconds=3),
                execution_timeout=timedelta(seconds=180),
                skip_on_exit_code=None,
            )
            if previous:
                previous >> task
            previous = task
    return dag


dataset = workflow("dataset", ("generate", "validate", "features", "qualify"))
model = workflow("model", ("restore", "validate", "train", "register"))
stream = workflow("stream", ("readiness", "publish", "verify", "report"))
