"""Opt-in, disposable Delta/SeaweedFS/Trino interoperability qualification.

Run twice in isolated environments with ``make test-trino-delta-runtime``.
Ordinary pytest never requires Docker or PyArrow.
"""

import hashlib
import io
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from liquiditygraph.analytics import query as gold_query

ROOT = Path.cwd()
TRINO = "sha256:a2a3151903663b9ac0a8e4079984562a52e87a2dd7df3ec4085126a5946d9b49"
SEAWEED = "sha256:6b131a5c6c7634c3dc0e0e92ed8412d54c5c84975209afdbb4ecb36003df46ec"
SCAN_FILES = {
    TRINO: (".build/m39/trino-scan.json", ".build/m34-trino-sbom.json"),
    SEAWEED: (".build/m39/seaweed-scan.json", ".build/m37/seaweed-sbom.json"),
}
SCAN_HASHES = {
    ".build/m34-trino-sbom.json": "f81868b324b427696da0143b3ca8904f1512d1de5ae2058e5b74c5df2ee99ebb",
    ".build/m37/seaweed-sbom.json": "05220587d8200679a0b90d6f4a3a342ede170e70a682830d64b94ead77858b4d",
}
BUCKET = "liquiditygraph-m39"
START = "2025-12-31T00:00:00+00:00"
END = "2026-01-01T00:01:00+00:00"
ROWS = [
    ("a", "2026-01-01 00:00:00.000000", "a", "b", 30, "settled"),
    ("a", "2026-01-01 00:00:00.000000", "a", "b", 30, "settled"),
    ("b", "2026-01-01 00:01:00.000000", "b", "a", 10, "settled"),
    (
        "c",
        "2026-01-01 00:01:00.000000",
        "a",
        "b",
        200,
        "rejected_insufficient_liquidity",
    ),
    ("d", "2026-01-01 00:01:01.000000", "a", "b", 99, "settled"),
]
GOLD_EXPECTED = {
    "flows": [["a", 10, 30, -20, 3, 1], ["b", 30, 10, 20, 3, 1]],
    "counterparties": [["a", "b", 30], ["b", "a", 10]],
    "concentration": [["a", 30, 30, 1.0, 1.0], ["b", 10, 10, 1.0, 1.0]],
    "stress": [["a", 20, 1, 3, 1 / 3], ["b", -20, 1, 3, 1 / 3]],
}
pytestmark = pytest.mark.skipif(
    os.getenv("LG_TRINO_DELTA_RUNTIME") != "1",
    reason="explicit security-gated disposable runtime qualification only",
)


def _docker(*args, timeout=30):
    try:
        return subprocess.check_output(
            ["docker", *map(str, args)],
            text=True,
            stderr=subprocess.STDOUT,
            timeout=timeout,
        ).strip()
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"docker {' '.join(map(str, args))}: {exc.output}") from exc


def _security_gate():
    if shutil.disk_usage(ROOT).free < 25 * 1024**3:
        raise RuntimeError("free disk reserve below 25 GiB; refusing runtime start")
    evidence = {}
    for image in (TRINO, SEAWEED):
        inspected = json.loads(_docker("image", "inspect", image))[0]
        assert inspected["Id"] == image and inspected["Architecture"] == "amd64"
        scan_path, sbom_path = SCAN_FILES[image]
        scan_file, sbom_file = ROOT / scan_path, ROOT / sbom_path
        assert scan_file.is_file() and sbom_file.is_file(), "scan/SBOM evidence missing"
        scan_bytes, sbom_bytes = scan_file.read_bytes(), sbom_file.read_bytes()
        assert hashlib.sha256(sbom_bytes).hexdigest() == SCAN_HASHES[sbom_path]
        scan = json.loads(scan_bytes)
        assert scan["Metadata"]["ImageID"] == image
        assert scan["Metadata"]["ImageConfig"]["architecture"] == "amd64"
        created = datetime.fromisoformat(scan["CreatedAt"])
        assert 0 <= (datetime.now(UTC) - created).total_seconds() < 86400
        results = [r for r in scan["Results"] if r.get("Packages")]
        assert results, "scan has no package inventory"
        findings = [
            {
                "id": item["VulnerabilityID"],
                "package": item["PkgName"],
                "installed": item["InstalledVersion"],
                "fixed": item.get("FixedVersion"),
                "severity": item["Severity"],
            }
            for result in results
            for item in result.get("Vulnerabilities", [])
        ]
        if findings:
            raise RuntimeError(
                f"security gate failed for {image}: {json.dumps(findings, sort_keys=True)}"
            )
        for database in ("db", "java-db"):
            metadata = json.loads(
                (ROOT / ".build/trivy" / database / "metadata.json").read_text()
            )
            assert datetime.now(UTC) < datetime.fromisoformat(metadata["NextUpdate"])
        evidence[image] = {
            "architecture": "amd64",
            "scan_sha256": hashlib.sha256(scan_bytes).hexdigest(),
            "sbom_sha256": hashlib.sha256(sbom_bytes).hexdigest(),
            "scan_created_at": scan["CreatedAt"],
            "high_critical": 0,
            "package_classes": sorted({r["Class"] for r in results}),
        }
    return evidence


def _port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Runtime:
    def __init__(self, home, run_id):
        self.home = Path(home)
        self.home.mkdir(mode=0o700)
        self.run_id = run_id
        self.network = f"lgm39-{run_id}"
        self.s3_name = f"lgm39-s3-{run_id}"
        self.trino_name = f"lgm39-trino-{run_id}"
        self.trino_port = _port()
        self.s3_port = _port()
        self.base = f"http://127.0.0.1:{self.trino_port}"
        self.s3_dir = self.home / "s3"
        self.data_dir = self.home / "trino-data"
        self.s3_dir.mkdir()
        self.data_dir.mkdir()
        # SeaweedFS's qualified image runs as uid 10001; this is disposable scratch.
        self.s3_dir.chmod(0o777)
        self._write_config()
        self.stopping = threading.Event()
        self.stats = {"trino": [], "seaweed": []}
        self.sampler = threading.Thread(target=self._sample, daemon=True)

    def _write_config(self):
        etc = self.home / "etc"
        (etc / "catalog").mkdir(parents=True)
        (etc / "config.properties").write_text(
            "coordinator=true\nnode-scheduler.include-coordinator=true\n"
            "http-server.http.port=8080\ndiscovery.uri=http://127.0.0.1:8080\n"
            "query.max-memory=512MB\nquery.max-memory-per-node=256MB\n"
        )
        (etc / "node.properties").write_text(
            "node.environment=qualification\nnode.id=liquiditygraph-m39\n"
            "node.data-dir=/data/trino\n"
        )
        (etc / "jvm.config").write_text(
            "-server\n-Xmx1536M\n-XX:+UseG1GC\n-Djdk.attach.allowAttachSelf=true\n"
        )
        (etc / "catalog/delta.properties").write_text(
            "connector.name=delta_lake\nhive.metastore=file\n"
            f"hive.metastore.catalog.dir=s3://{BUCKET}/metastore\n"
            "fs.s3.enabled=true\ns3.endpoint=http://m39-s3:8333\n"
            "s3.region=us-east-1\ns3.path-style-access=true\n"
            "s3.aws-access-key=qualification\ns3.aws-secret-key=qualification\n"
            "delta.register-table-procedure.enabled=true\n"
        )

    def _sample(self):
        while not self.stopping.is_set():
            for key, name in (("trino", self.trino_name), ("seaweed", self.s3_name)):
                try:
                    raw = _docker(
                        "stats",
                        "--no-stream",
                        "--format",
                        "{{json .}}",
                        name,
                        timeout=5,
                    )
                    value = json.loads(raw)
                    amount = value["MemUsage"].split(" / ")[0].strip()
                    scale = 1024 if amount.endswith("GiB") else 1
                    mem = int(
                        float(amount.removesuffix("GiB").removesuffix("MiB")) * scale
                    )
                    cpu = float(value["CPUPerc"].removesuffix("%"))
                    self.stats[key].append({"memory_mib": mem, "cpu_percent": cpu})
                except (
                    RuntimeError,
                    subprocess.SubprocessError,
                    ValueError,
                    KeyError,
                    json.JSONDecodeError,
                ):
                    pass
            self.stopping.wait(0.5)

    def start_s3(self):
        _docker(
            "run",
            "-d",
            "--name",
            self.s3_name,
            "--network",
            self.network,
            "--network-alias",
            "m39-s3",
            "--memory",
            "768m",
            "--cpus",
            "1",
            "-p",
            f"127.0.0.1:{self.s3_port}:8333",
            "-v",
            f"{self.s3_dir}:/data",
            SEAWEED,
            "mini",
            "-dir=/data",
            "-admin.ui=false",
        )

    def start_trino(self, invalid_catalog=False):
        if invalid_catalog:
            (self.home / "etc/catalog/broken.properties").write_text(
                "connector.name=liquiditygraph_missing_connector\n"
            )
        _docker(
            "run",
            "-d",
            "--name",
            self.trino_name,
            "--network",
            self.network,
            "--memory",
            "3g",
            "--cpus",
            "2",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,size=128m",
            "-p",
            f"127.0.0.1:{self.trino_port}:8080",
            "-v",
            f"{self.home / 'etc'}:/etc/trino:ro",
            "-v",
            f"{self.data_dir}:/data/trino",
            TRINO,
        )

    def ready_s3(self, timeout=45):
        deadline = time.monotonic() + timeout
        client = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{self.s3_port}",
            aws_access_key_id="qualification",
            aws_secret_access_key="qualification",
            region_name="us-east-1",
            config=Config(
                s3={"addressing_style": "path"}, connect_timeout=1, read_timeout=2
            ),
        )
        last = None
        while time.monotonic() < deadline:
            try:
                client.list_buckets()
                return client
            except (BotoCoreError, ClientError, OSError) as exc:
                last = str(exc)
                time.sleep(0.2)
        raise TimeoutError(f"SeaweedFS readiness after {timeout}s; last error: {last}")

    def ready_trino(self, timeout=120):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                request = urllib.request.Request(f"{self.base}/v1/info")
                with urllib.request.urlopen(request, timeout=2) as response:
                    info = json.load(response)
                if not info.get("starting") and info["nodeVersion"]["version"] == "484":
                    return
                last = str(info)
            except (OSError, ValueError, KeyError) as exc:
                last = str(exc)
            time.sleep(0.25)
        logs = _docker("logs", self.trino_name, timeout=15)
        raise TimeoutError(
            f"Trino readiness after {timeout}s; last={last}; logs={logs[-6000:]}"
        )

    def sql(self, statement, timeout=60):
        started = time.perf_counter()
        body = statement.encode()
        headers = {
            "X-Trino-User": "qualification",
            "X-Trino-Catalog": "delta",
            "X-Trino-Schema": "finance",
            "Content-Type": "text/plain; charset=utf-8",
        }
        request = urllib.request.Request(
            f"{self.base}/v1/statement", data=body, headers=headers
        )
        current = None
        rows = []
        columns = []
        query_id = None
        deadline = time.monotonic() + timeout
        try:
            with urllib.request.urlopen(request, timeout=min(5, timeout)) as response:
                result = json.load(response)
            while True:
                query_id = result.get("id", query_id)
                columns = result.get("columns", columns)
                rows.extend(result.get("data", []))
                if result.get("error"):
                    raise RuntimeError(
                        f"Trino query {query_id} failed: {result['error']}"
                    )
                current = result.get("nextUri")
                if not current:
                    return rows, {
                        "duration_seconds": time.perf_counter() - started,
                        "query_id": query_id,
                        "columns": columns,
                    }
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Trino query {query_id} exceeded {timeout}s")
                parsed = urllib.parse.urlsplit(current)
                safe_url = urllib.parse.urlunsplit(
                    (
                        self.base.split(":")[0],
                        self.base.split("//", 1)[1].split(":")[0]
                        + f":{self.trino_port}",
                        parsed.path,
                        parsed.query,
                        "",
                    )
                )
                with urllib.request.urlopen(
                    urllib.request.Request(
                        safe_url, headers={"X-Trino-User": "qualification"}
                    ),
                    timeout=min(5, max(0.1, deadline - time.monotonic())),
                ) as response:
                    result = json.load(response)
        except Exception:
            if current:
                parsed = urllib.parse.urlsplit(current)
                host = urllib.parse.urlsplit(self.base).netloc
                cancel = urllib.parse.urlunsplit(
                    ("http", host, parsed.path, parsed.query, "")
                )
                try:
                    urllib.request.urlopen(
                        urllib.request.Request(
                            cancel,
                            method="DELETE",
                            headers={"X-Trino-User": "qualification"},
                        ),
                        timeout=2,
                    ).close()
                except OSError:
                    pass
            raise

    def close(self):
        self.stopping.set()
        if self.sampler.is_alive():
            self.sampler.join(timeout=3)
        for name in (self.trino_name, self.s3_name):
            try:
                _docker("rm", "-f", name)
            except RuntimeError:
                pass
        try:
            _docker("network", "rm", self.network)
        except RuntimeError:
            pass


def _literal_sql(sql, params):
    for value in params:
        escaped = value.replace("'", "''")
        sql = sql.replace("?", f"'{escaped}'", 1)
    assert "?" not in sql
    return sql


def _delta_snapshot(client, prefix, bucket=BUCKET):
    import pyarrow.parquet as pq

    paginator = client.get_paginator("list_objects_v2")
    keys = [
        obj["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
        for obj in page.get("Contents", [])
    ]
    log_keys = sorted(
        key
        for key in keys
        if "/_delta_log/" in key and re.fullmatch(r"\d{20}\.json", Path(key).name)
    )
    assert log_keys, f"Delta transaction log missing under {prefix}"
    active = {}
    versions = []
    actions = []
    for key in log_keys:
        version = int(Path(key).name[:20])
        versions.append(version)
        lines = client.get_object(Bucket=bucket, Key=key)["Body"].read().splitlines()
        current_actions = [json.loads(line) for line in lines]
        actions.extend(current_actions)
        for action in current_actions:
            if "add" in action:
                active[action["add"]["path"]] = action["add"]
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
    assert versions == list(range(versions[0], versions[-1] + 1)), versions
    metadata = [item["metaData"] for item in actions if "metaData" in item]
    protocol = [item["protocol"] for item in actions if "protocol" in item]
    assert metadata and protocol, "Delta metadata/protocol actions missing"
    result = []
    for relative, add in sorted(active.items()):
        key = f"{prefix}/{relative}"
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        assert body[:4] == b"PAR1" and body[-4:] == b"PAR1", key
        parquet = pq.ParquetFile(io.BytesIO(body))
        table = parquet.read()
        for row in table.to_pylist():
            for column, value in row.items():
                if isinstance(value, datetime):
                    row[column] = value.strftime("%Y-%m-%d %H:%M:%S.%f")
            result.append(row)
    return {
        "versions": versions,
        "actions": actions,
        "active": active,
        "metadata": metadata[-1],
        "protocol": protocol[-1],
        "rows": result,
        "keys": keys,
    }


def _verify_delta(
    client, prefix, expected_schema, expected_rows, expected_version_min=0
):
    snapshot = _delta_snapshot(client, prefix)
    assert snapshot["versions"][-1] >= expected_version_min
    schema = json.loads(snapshot["metadata"]["schemaString"])
    assert [
        (f["name"], f["type"], f["nullable"]) for f in schema["fields"]
    ] == expected_schema
    actual_rows = sorted(
        snapshot["rows"], key=lambda row: tuple(str(v) for v in row.values())
    )
    target_rows = sorted(
        expected_rows, key=lambda row: tuple(str(v) for v in row.values())
    )
    assert actual_rows == target_rows
    assert len(actual_rows) == sum(
        item["add"]["stats"] and json.loads(item["add"]["stats"])["numRecords"] or 0
        for item in snapshot["actions"]
        if "add" in item and item["add"]["path"] in snapshot["active"]
    )
    fields = snapshot["metadata"]["schemaString"]
    assert '"name":"amount"' in fields and '"type":"long"' in fields
    assert all(
        row["amount"] is None or isinstance(row["amount"], int) for row in actual_rows
    )
    return snapshot


def _expected_gold(kind):
    sql, params = gold_query(kind, "delta.finance.silver", START, END)
    return sql, params


def _run_gold(runtime):
    results = {}
    for kind, wanted in GOLD_EXPECTED.items():
        sql, params = _expected_gold(kind)
        rows, meta = runtime.sql(_literal_sql(sql, params))
        normalized = []
        for row in rows:
            values = list(row)
            for index, value in enumerate(values):
                if isinstance(value, str) and re.fullmatch(r"-?\d+\.\d+", value):
                    values[index] = float(value)
            normalized.append(values)
        assert normalized == wanted, (
            f"Gold {kind}: actual={normalized} expected={wanted}"
        )
        results[kind] = {
            "rows": normalized,
            "duration_seconds": meta["duration_seconds"],
            "query_id": meta["query_id"],
        }
    return results


def _invalid_catalog(runtime):
    _docker("rm", "-f", runtime.trino_name)
    runtime.start_trino(invalid_catalog=True)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        state = json.loads(
            _docker("inspect", "-f", "{{json .State}}", runtime.trino_name)
        )
        if state["Status"] == "exited":
            logs = _docker("logs", runtime.trino_name, timeout=15)
            assert "liquiditygraph_missing_connector" in logs, logs[-6000:]
            assert "catalog" in logs.lower() or "connector" in logs.lower()
            diagnostic = "\n".join(
                line
                for line in logs.splitlines()
                if "liquiditygraph_missing_connector" in line
                or "catalog" in line.lower()
                or "connector" in line.lower()
            )[:1200]
            _docker("rm", "-f", runtime.trino_name)
            (runtime.home / "etc/catalog/broken.properties").unlink()
            recovered = time.perf_counter()
            runtime.start_trino()
            runtime.ready_trino(timeout=120)
            assert runtime.sql(
                "SELECT amount FROM delta.finance.payments WHERE event_id='exact'"
            )[0] == [[9007199254740993]]
            return {
                "detected": True,
                "exit_code": state["ExitCode"],
                "diagnostic": diagnostic,
                "corrected_configuration_recovery_seconds": time.perf_counter()
                - recovered,
            }
        time.sleep(0.25)
    logs = _docker("logs", runtime.trino_name, timeout=15)
    raise AssertionError(f"invalid catalog was not rejected before 90s: {logs[-6000:]}")


def test_reproducible_delta_trino_qualification(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    run_id = uuid.uuid4().hex[:8]
    runtime = Runtime(tmp_path / f"lg-m39-{run_id}", run_id)
    report = {
        "schema_version": 1,
        "run_id": run_id,
        "runtime": {
            "trino_image_id": TRINO,
            "seaweedfs_image_id": SEAWEED,
        },
        "results": {},
        "failures": [],
        "resources": {"docker_memory_limit_mib": 768 + 3072},
    }
    bytes_before = sum(p.stat().st_size for p in runtime.home.rglob("*") if p.is_file())
    started = time.perf_counter()
    try:
        try:
            report["runtime"]["security"] = _security_gate()
        except (
            RuntimeError,
            AssertionError,
            OSError,
            ValueError,
            KeyError,
            subprocess.SubprocessError,
        ) as exc:
            report["status"] = "BLOCKED_SECURITY_GATE"
            report["blocker"] = str(exc)
            raise
        report["status"] = "RUNNING"
        _docker("network", "create", runtime.network)
        runtime.start_s3()
        s3_ready_start = time.perf_counter()
        client = runtime.ready_s3()
        report["results"]["seaweed_startup_and_readiness_seconds"] = (
            time.perf_counter() - s3_ready_start
        )
        client.create_bucket(Bucket=BUCKET)
        runtime.start_trino()
        trino_started = time.perf_counter()
        runtime.ready_trino()
        report["results"]["trino_startup_and_readiness_seconds"] = (
            time.perf_counter() - trino_started
        )
        runtime.sampler.start()

        runtime.sql(
            f"CREATE SCHEMA delta.finance WITH (location='s3://{BUCKET}/finance')"
        )
        runtime.sql(
            "CREATE TABLE delta.finance.silver (event_id VARCHAR, timestamp TIMESTAMP(6), sender VARCHAR, receiver VARCHAR, amount BIGINT, outcome VARCHAR) WITH (location='s3://liquiditygraph-m39/finance/silver')"
        )
        values = ",".join(
            "("
            + ",".join(
                (
                    f"'{v.replace(chr(39), chr(39) * 2)}'"
                    if isinstance(v, str)
                    else str(v)
                )
                for v in row
            )
            + ")"
            for row in ROWS
        )
        runtime.sql("INSERT INTO delta.finance.silver VALUES " + values)
        payment_prefix = "finance/payments"
        runtime.sql(
            f"CREATE TABLE delta.finance.payments (event_id VARCHAR, amount BIGINT) WITH (location='s3://{BUCKET}/{payment_prefix}')"
        )
        runtime.sql(
            "INSERT INTO delta.finance.payments VALUES ('exact',9007199254740993),('small',7)"
        )
        silver_expected = [
            dict(
                zip(
                    (
                        "event_id",
                        "timestamp",
                        "sender",
                        "receiver",
                        "amount",
                        "outcome",
                    ),
                    row,
                    strict=True,
                )
            )
            for row in ROWS
        ]
        silver_snapshot = _verify_delta(
            client,
            "finance/silver",
            [
                ("event_id", "string", True),
                ("timestamp", "timestamp_ntz", True),
                ("sender", "string", True),
                ("receiver", "string", True),
                ("amount", "long", True),
                ("outcome", "string", True),
            ],
            silver_expected,
        )
        payment_snapshot = _verify_delta(
            client,
            payment_prefix,
            [("event_id", "string", True), ("amount", "long", True)],
            [
                {"event_id": "exact", "amount": 9007199254740993},
                {"event_id": "small", "amount": 7},
            ],
        )
        arrow_schemas = {}
        for name, snapshot in (
            ("silver", silver_snapshot),
            ("payments", payment_snapshot),
        ):
            parquet_keys = [
                f"{('finance/silver' if name == 'silver' else payment_prefix)}/{path}"
                for path in snapshot["active"]
            ]
            parquet = pq.ParquetFile(
                io.BytesIO(
                    client.get_object(Bucket=BUCKET, Key=parquet_keys[0])["Body"].read()
                )
            )
            arrow_schemas[name] = {
                "physical_schema": str(parquet.schema),
                "logical_schema": str(parquet.schema_arrow),
                "rows": parquet.metadata.num_rows,
                "row_groups": parquet.metadata.num_row_groups,
            }
            assert all(field.nullable for field in parquet.schema_arrow)
            assert sum(
                pq.ParquetFile(
                    io.BytesIO(client.get_object(Bucket=BUCKET, Key=k)["Body"].read())
                ).metadata.num_rows
                for k in parquet_keys
            ) == len(snapshot["rows"])
            assert parquet.schema_arrow.field("amount").type == pa.int64()
        assert any(
            row["amount"] == 9007199254740993 for row in payment_snapshot["rows"]
        )
        report["results"].update(
            {
                "delta_silver_versions": silver_snapshot["versions"],
                "delta_payment_versions": payment_snapshot["versions"],
                "silver_actions": [
                    sorted(action) for action in silver_snapshot["actions"]
                ],
                "payments_actions": [
                    sorted(action) for action in payment_snapshot["actions"]
                ],
                "parquet": arrow_schemas,
                "exact_bigint": 9007199254740993,
            }
        )

        gold_before = _run_gold(runtime)
        update_start = time.perf_counter()
        runtime.sql("UPDATE delta.finance.payments SET amount=8 WHERE event_id='small'")
        updated, update_meta = runtime.sql(
            "SELECT event_id,amount FROM delta.finance.payments ORDER BY event_id"
        )
        assert updated == [["exact", 9007199254740993], ["small", 8]]
        report["results"]["committed_update_seconds"] = (
            time.perf_counter() - update_start
        )
        assert update_meta["query_id"]
        payments_updated = _verify_delta(
            client,
            payment_prefix,
            [("event_id", "string", True), ("amount", "long", True)],
            [
                {"event_id": "exact", "amount": 9007199254740993},
                {"event_id": "small", "amount": 8},
            ],
            expected_version_min=2,
        )
        report["results"]["payment_versions_after_update"] = payments_updated[
            "versions"
        ]
        report["results"]["gold_queries_before_restart"] = gold_before

        # Storage outage must surface as a bounded failed SQL operation, then recover.
        _docker("stop", runtime.s3_name, timeout=15)
        outage_start = time.perf_counter()
        outage_detected = False
        try:
            runtime.sql(
                "CREATE TABLE delta.finance.outage_probe (id BIGINT) WITH (location='s3://liquiditygraph-m39/outage-probe')",
                timeout=25,
            )
        except (RuntimeError, TimeoutError, OSError, urllib.error.URLError) as exc:
            outage_detected = True
            report["failures"].append(
                {
                    "scenario": "object_storage_unavailable",
                    "diagnostic": str(exc)[:1200],
                    "detected_within_seconds": time.perf_counter() - outage_start,
                }
            )
        assert outage_detected, "Trino did not report object-storage outage within 25s"
        recover_start = time.perf_counter()
        client = runtime.ready_s3(timeout=45)
        recovered_rows, _ = runtime.sql(
            "SELECT event_id,amount FROM delta.finance.payments ORDER BY event_id"
        )
        assert recovered_rows == [["exact", 9007199254740993], ["small", 8]]
        report["results"]["object_storage_recovery_seconds"] = (
            time.perf_counter() - recover_start
        )

        # A Trino process interruption is an immediate client failure and restart recovery.
        _docker("stop", runtime.trino_name, timeout=20)
        trino_failure_start = time.perf_counter()
        try:
            runtime.sql("SELECT 1", timeout=3)
            raise AssertionError("SQL unexpectedly succeeded while Trino was stopped")
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            report["failures"].append(
                {
                    "scenario": "trino_interruption",
                    "diagnostic": str(exc)[:1200],
                    "detected_within_seconds": time.perf_counter()
                    - trino_failure_start,
                }
            )
        restart_start = time.perf_counter()
        _docker("start", runtime.trino_name)
        runtime.ready_trino(timeout=120)
        assert runtime.sql(
            "SELECT event_id,amount FROM delta.finance.payments ORDER BY event_id"
        )[0] == [["exact", 9007199254740993], ["small", 8]]
        report["results"]["trino_restart_and_persistence_seconds"] = (
            time.perf_counter() - restart_start
        )
        gold_after = _run_gold(runtime)
        assert {key: value["rows"] for key, value in gold_after.items()} == {
            key: value["rows"] for key, value in gold_before.items()
        }
        report["results"]["gold_queries_after_restart"] = gold_after

        # Invalid catalog configuration must terminate with a useful startup error.
        _docker("start", runtime.s3_name)
        client = runtime.ready_s3(timeout=45)
        invalid_catalog = _invalid_catalog(runtime)
        report["results"]["invalid_catalog"] = invalid_catalog
        report["failures"].append(
            {
                "scenario": "invalid_catalog",
                "detected": True,
                "diagnostic": invalid_catalog["diagnostic"],
            }
        )
        report["results"]["total_elapsed_seconds"] = time.perf_counter() - started
        report["resources"]["peak_container_stats"] = {
            key: {
                "peak_memory_mib": max((s["memory_mib"] for s in samples), default=0),
                "peak_cpu_percent_sample": max(
                    (s["cpu_percent"] for s in samples), default=0
                ),
            }
            for key, samples in runtime.stats.items()
        }
        report["resources"]["storage_bytes"] = sum(
            p.stat().st_size for p in runtime.home.rglob("*") if p.is_file()
        )
        report["resources"]["scratch_growth_bytes"] = (
            report["resources"]["storage_bytes"] - bytes_before
        )
        logical_results = {
            "gold": {key: value["rows"] for key, value in gold_before.items()},
            "payments": [["exact", 9007199254740993], ["small", 8]],
        }
        report["logical_result_sha256"] = hashlib.sha256(
            json.dumps(logical_results, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        report["status"] = "PASS"
    finally:
        if report.get("status") == "RUNNING":
            report["status"] = "FAILED"
        runtime.close()
        remaining = subprocess.run(
            [
                "docker",
                "ps",
                "-a",
                "--filter",
                f"name=lgm39-.*-{run_id}",
                "--format",
                "{{.Names}}",
            ],
            check=False,
            text=True,
            capture_output=True,
            timeout=15,
        )
        report["cleanup"] = {
            "containers_removed": not remaining.stdout.strip(),
            "network_removed": subprocess.run(
                ["docker", "network", "inspect", runtime.network],
                check=False,
                capture_output=True,
                timeout=10,
            ).returncode
            != 0,
        }
        report_path = Path(
            os.environ.get(
                "LG_QUALIFICATION_REPORT", tmp_path / f"report-{run_id}.json"
            )
        )
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        assert (
            report["cleanup"]["containers_removed"]
            and report["cleanup"]["network_removed"]
        ), "qualified disposable resource cleanup incomplete"
    assert len(report["failures"]) == 3
    assert report["resources"]["peak_container_stats"]["trino"]["peak_memory_mib"] > 0
