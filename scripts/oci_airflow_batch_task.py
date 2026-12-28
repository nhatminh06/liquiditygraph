import json
import ssl
import sys
import time
import urllib.request
from pathlib import Path
from urllib.error import HTTPError

ROOT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
CTX = ssl.create_default_context(cafile=str(ROOT / "ca.crt"))


def api(path, method="GET", data=None):
    request = urllib.request.Request(
        "https://kubernetes.default.svc" + path,
        data=None if data is None else json.dumps(data).encode(),
        headers={
            "Authorization": "Bearer " + (ROOT / "token").read_text().strip(),
            "Content-Type": "application/json",
        },
        method=method,
    )
    with urllib.request.urlopen(request, context=CTX, timeout=10) as r:
        return json.load(r)


def scale(n):
    path = "/apis/apps/v1/namespaces/lg-batch/deployments/trino-delta/scale"
    s = api(path)
    s["spec"]["replicas"] = n
    api(path, "PUT", s)


def wait(predicate, seconds=600):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(1)
    raise TimeoutError("bounded batch task deadline")


def sql(statement):
    request = urllib.request.Request(
        "http://trino-delta.lg-batch.svc.cluster.local:8080/v1/statement",
        data=statement.encode(),
        headers={"X-Trino-User": "liquiditygraph-owner", "Content-Type": "text/plain"},
    )
    with urllib.request.urlopen(request, timeout=15) as r:
        page = json.load(r)
    rows = []
    deadline = time.monotonic() + 180
    while True:
        if page.get("error"):
            raise RuntimeError(json.dumps(page["error"]))
        rows.extend(page.get("data", []))
        if not page.get("nextUri"):
            return rows
        if time.monotonic() > deadline:
            raise TimeoutError("query deadline")
        with urllib.request.urlopen(page["nextUri"], timeout=15) as r:
            page = json.load(r)


if sys.argv[1] == "spark":
    scale(0)
    wait(
        lambda: (
            api("/apis/apps/v1/namespaces/lg-batch/deployments/trino-delta")
            .get("status", {})
            .get("replicas", 0)
            == 0
        ),
        120,
    )
    job = json.loads(Path("/runner/spark-job.json").read_text())
    try:
        existing = api(
            "/apis/batch/v1/namespaces/lg-batch/jobs/" + job["metadata"]["name"]
        )
    except HTTPError as exc:
        if exc.code != 404:
            raise
        api("/apis/batch/v1/namespaces/lg-batch/jobs", "POST", job)
    else:
        assert existing["status"].get("succeeded") == 1
        assert (
            existing["spec"]["template"]["spec"]["containers"][0]["image"]
            == job["spec"]["template"]["spec"]["containers"][0]["image"]
        ), "existing Spark image differs from approved image"

    def done():
        status = api(
            "/apis/batch/v1/namespaces/lg-batch/jobs/" + job["metadata"]["name"]
        ).get("status", {})
        if status.get("failed", 0):
            raise RuntimeError("Airflow Spark Job failed")
        return status.get("succeeded", 0) == 1

    wait(done)
    actual = json.loads(Path("/data/mii1-minio-pilot-result.json").read_text())[
        "delta_readback"
    ]
    expected = json.loads(Path("/runner/reference.json").read_text())
    assert (
        actual["records"] == expected["records"]
        and actual["amount_total"] == expected["amount_total"]
        and actual["unique_ids"] == expected["records"]
    )
    print(json.dumps({"task": "spark", "actual": actual}), flush=True)
else:
    scale(1)

    def ready():
        try:
            with urllib.request.urlopen(
                "http://trino-delta.lg-batch.svc.cluster.local:8080/v1/info", timeout=3
            ) as r:
                return not json.load(r)["starting"]
        except OSError:
            return False

    wait(ready, 240)
    sql(
        "CREATE SCHEMA IF NOT EXISTS delta.batch WITH "
        "(location='s3://liquiditygraph/delta/')"
    )
    sql(
        "CALL delta.system.register_table(schema_name => 'batch', "
        "table_name => 'mii1_minio_pilot', "
        "table_location => 's3://liquiditygraph/delta/mii1-minio-pilot')"
    )
    result = sql(
        "SELECT count(*),count(DISTINCT event_id),sum(amount) "
        "FROM delta.batch.mii1_minio_pilot"
    )
    expected = json.loads(Path("/runner/reference.json").read_text())
    assert result == [
        [expected["records"], expected["records"], expected["amount_total"]]
    ]
    print(json.dumps({"task": "trino", "actual": result}), flush=True)
