.PHONY: setup test lint format check
setup:
	uv sync --locked

test:
	uv run --locked pytest

lint:
	uv run --locked ruff check .

format:
	uv run --locked ruff format .

check:
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked pytest

.PHONY: helm-schema
helm-schema:
	.venv/bin/python scripts/helm_schema.py

.PHONY: oci-resource-check
oci-resource-check:
	helm template liquiditygraph charts/liquiditygraph -n liquiditygraph -f .build/oci-m3/values.yaml > .build/oci-m3/resource-render.yaml
	.venv/bin/python scripts/oci_resource_budget.py .build/oci-m3/resource-render.yaml

.PHONY: argocd-schema
argocd-schema:
	UV_CACHE_DIR="$(CURDIR)/.build/uv-cache" uv run --locked python scripts/argocd_schema.py

.PHONY: m43-preflight
m43-preflight:
	python3 scripts/m43_preflight.py

.PHONY: notebooks
notebooks:
	uv run --locked python -c 'from liquiditygraph.lifecycle import execute_notebooks; execute_notebooks()'

# Two fully isolated repetitions prove deterministic logical results and cleanup.
.PHONY: test-trino-delta-runtime
test-trino-delta-runtime:
	@python3 -c 'import shutil; assert shutil.disk_usage(".").free >= 25 * 1024**3, "disk reserve below 25 GiB"'
	mkdir -p .build/m39
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy image --cache-dir .build/trivy --image-src docker --scanners vuln --severity HIGH,CRITICAL --exit-code 0 --format json --output .build/m39/trino-scan.json sha256:a2a3151903663b9ac0a8e4079984562a52e87a2dd7df3ec4085126a5946d9b49
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy image --cache-dir .build/trivy --image-src docker --scanners vuln --severity HIGH,CRITICAL --exit-code 0 --format json --output .build/m39/seaweed-scan.json sha256:6b131a5c6c7634c3dc0e0e92ed8412d54c5c84975209afdbb4ecb36003df46ec
	@set +e; \
	LG_TRINO_DELTA_RUNTIME=1 LG_QUALIFICATION_REPORT="$(CURDIR)/.build/m39/run1.json" uv run --locked --group qualification pytest tests/test_trino_delta_runtime.py -s --no-cov; first=$$?; \
	LG_TRINO_DELTA_RUNTIME=1 LG_QUALIFICATION_REPORT="$(CURDIR)/.build/m39/run2.json" uv run --locked --group qualification pytest tests/test_trino_delta_runtime.py -s --no-cov; second=$$?; \
	python3 -c 'import json; a=json.load(open(".build/m39/run1.json")); b=json.load(open(".build/m39/run2.json")); assert a["cleanup"] == b["cleanup"] == {"containers_removed": True, "network_removed": True}; assert a["status"] == b["status"] == "PASS", (a.get("status"), a.get("blocker"), b.get("status"), b.get("blocker")); assert a["logical_result_sha256"] == b["logical_result_sha256"], (a["logical_result_sha256"], b["logical_result_sha256"]); print("independent runtime reproductions have equal logical results:", a["logical_result_sha256"])'; compare=$$?; \
	test $$first -eq 0 -a $$second -eq 0 -a $$compare -eq 0

# Workspace storage avoids the small /tmp tmpfs; no Java scanning is disabled.
SPARK_IMAGE ?= cogniflow-spark:3.5.5-delta-3.3.2
.PHONY: scan-spark
scan-spark:
	@python3 -c 'import shutil; assert shutil.disk_usage(".").free >= 25 * 1024**3, "disk reserve below 25 GiB"'
	mkdir -p .build/trivy .build/scanner-tmp
	@python3 -c 'from pathlib import Path; assert all(sum(p.stat().st_size for p in Path(d).rglob("*") if p.is_file()) <= 5 * 1024**3 for d in (".build/trivy", ".build/scanner-tmp")), "scanner storage exceeds 5 GiB budget"'
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy image --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/spark-security.json "$(SPARK_IMAGE)"

# Airflow stays separate from the Python 3.14 application environment.
AIRFLOW_PYTHON ?= $(CURDIR)/.build/python-3.13.18/python/bin/python3.13
.PHONY: setup-airflow scan-airflow test-airflow
setup-airflow:
	test -x "$(AIRFLOW_PYTHON)"
	UV_PROJECT_ENVIRONMENT="$(CURDIR)/.build/airflow-venv" uv sync --project orchestration --locked --python "$(AIRFLOW_PYTHON)"

scan-airflow:
	@python3 -c 'import shutil; assert shutil.disk_usage(".").free >= 25 * 1024**3, "disk reserve below 25 GiB"'
	mkdir -p .build/trivy .build/scanner-tmp
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy fs --cache-dir .build/trivy --scanners vuln --include-dev-deps --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/m33-airflow-lock-scan.json orchestration/uv.lock
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy rootfs --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/m33-airflow-installed-scan.json .build/airflow-venv
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy rootfs --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/m33-python-sanitized-scan.json .build/python-3.13.18/python
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy rootfs --cache-dir .build/trivy --scanners vuln --format cyclonedx --output .build/m33-airflow-installed-sbom.json .build/airflow-venv
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy fs --cache-dir .build/trivy --include-dev-deps --format cyclonedx --output .build/m33-airflow-lock-sbom.json orchestration/uv.lock

# Full coverage remains make check's gate; this target isolates real services.
test-airflow: scan-airflow
	LG_TEST_AIRFLOW=1 uv run --locked pytest tests/test_airflow_runtime.py --no-cov
