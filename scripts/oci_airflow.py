"""Run two bounded dataset DAG trials through the actual Airflow scheduler."""

import json
import os
import secrets
import sqlite3
import subprocess
import time
from pathlib import Path

dag_id = os.environ.get("LG_AIRFLOW_DAG", "liquiditygraph_dataset")
stages = os.environ.get(
    "LG_AIRFLOW_STAGES", "generate,validate,features,qualify"
).split(",")

home = Path(os.environ.get("AIRFLOW_HOME", "/tmp/lg-airflow"))
home.mkdir(parents=True, exist_ok=True)
env = {
    **os.environ,
    "AIRFLOW_HOME": str(home),
    "AIRFLOW__CORE__DAGS_FOLDER": os.environ.get(
        "LG_AIRFLOW_DAGS_FOLDER", "/app/orchestration/dags"
    ),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
    "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
    "AIRFLOW__CORE__PARALLELISM": "1",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/airflow.db",
    "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_hex(32),
    "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": "http://127.0.0.1:8080/execution/",
    "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "2",
    "AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL": "2",
    "AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES": "1",
    "OMP_NUM_THREADS": "1",
    "OPENBLAS_NUM_THREADS": "1",
}


def cli(*args):
    subprocess.run(["airflow", *args], env=env, check=True, timeout=90)


def query(sql, args=()):
    with sqlite3.connect(home / "airflow.db") as db:
        return db.execute(sql, args).fetchall()


def wait(predicate, seconds=600):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.5)
    raise TimeoutError("Airflow acceptance deadline exceeded")


processes = []
try:
    cli("db", "migrate")
    for args in (
        ("api-server", "--host", "127.0.0.1", "--workers", "1"),
        ("dag-processor",),
        ("scheduler",),
    ):
        log = (home / (args[0] + ".log")).open("w")
        processes.append(
            subprocess.Popen(["airflow", *args], env=env, stdout=log, stderr=log)
        )
    wait(lambda: query("select dag_id from dag where dag_id=?", (dag_id,)))
    cli("dags", "unpause", dag_id)
    runs = []
    for index in range(1, int(os.environ.get("LG_AIRFLOW_RUNS", "2")) + 1):
        run = f"oci-dataset-{index}"
        cli(
            "dags",
            "trigger",
            dag_id,
            "-r",
            run,
            "-c",
            '{"transactions":1000,"seed":42}',
        )
        state = wait(
            lambda run=run: query(
                "select state from dag_run where run_id=? and state in ('success','failed')",
                (run,),
            )
        )
        assert state == [("success",)], state
        tasks = query(
            "select task_id,state,start_date,end_date from task_instance where run_id=? order by start_date",
            (run,),
        )
        assert [x[0] for x in tasks] == stages
        assert all(x[1] == "success" for x in tasks)
        runs.append({"run": run, "tasks": tasks})
    if dag_id == "liquiditygraph_dataset":
        artifacts = list(Path("/app/.build/workflows/dataset").glob("*/qualified.json"))
        assert len(artifacts) == 1
        print(
            json.dumps(
                {"runs": runs, "artifact": json.loads(artifacts[0].read_text())}
            ),
            flush=True,
        )
    else:
        print(json.dumps({"runs": runs}), flush=True)

finally:
    for path in sorted(home.rglob("*.log")):
        if path.is_file():
            print(
                f"LOG {path}:\n{path.read_text(errors='replace')[-12000:]}", flush=True
            )
    for process in processes:
        process.terminate()
    for process in processes:
        process.wait(timeout=30)
