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

.PHONY: notebooks
notebooks:
	uv run --locked python -c 'from liquiditygraph.lifecycle import execute_notebooks; execute_notebooks()'

# Workspace storage avoids the small /tmp tmpfs; no Java scanning is disabled.
SPARK_IMAGE ?= cogniflow-spark:3.5.5-delta-3.3.2
.PHONY: scan-spark
scan-spark:
	@python3 -c 'import shutil; assert shutil.disk_usage(".").free >= 25 * 1024**3, "disk reserve below 25 GiB"'
	mkdir -p .build/trivy .build/scanner-tmp
	@python3 -c 'from pathlib import Path; assert all(sum(p.stat().st_size for p in Path(d).rglob("*") if p.is_file()) <= 5 * 1024**3 for d in (".build/trivy", ".build/scanner-tmp")), "scanner storage exceeds 5 GiB budget"'
	TMPDIR="$(CURDIR)/.build/scanner-tmp" trivy image --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/spark-security.json "$(SPARK_IMAGE)"
