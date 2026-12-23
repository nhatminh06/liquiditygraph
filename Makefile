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
