# LiquidityGraph

A planned distributed financial risk intelligence and MLOps platform. M0.0 documents architecture and qualification gates; it deploys no services or models. Public observations, synthetic transactions and simulated exposures remain distinct. No verified interbank exposures or liquidity-event labels are claimed.

- [Agent instructions](AGENTS.md)
- [Roadmap and provisional course requirements](docs/ROADMAP.md)
- [Architecture, decisions, qualification and budgets](docs/ARCHITECTURE.md)

## Python development

Use Python 3.14 and uv. Run `make setup` to install locked dependencies, `make test` for Pytest with the 81% coverage gate, `make lint` for Ruff, `make format` to format code, and `make check` for all local gates. CI runs the same `make check` command on pushes and pull requests.

Next: M1 financial data contracts and baseline. Infrastructure dependencies will be qualified when their implementation begins. Cloud provisioning requires separate authorization.

## Synthetic transactions

Run `uv run --locked python -m liquiditygraph generate --institutions 20 --transactions 10000 --seed 42 --scenario normal --output data/transactions.jsonl`, then `uv run --locked python -m liquiditygraph validate --input data/transactions.jsonl`. Amounts and initial liquidity are integer USD cents. Scenarios are `normal`, `pressure` (80% of sends are attempted from institution 000), and `elevated` (five times the event frequency). The start time must include a UTC offset. JSONL output and its manifest are ignored by Git under `data/`.

This is an educational closed-system settlement model: a successful event moves funds between institutions, and insufficient funds rejects the event without changing balances. It is not a banking ledger or regulatory risk model. All records are synthetic and contain no real personal identifiers or verified liquidity-event labels.

Independent dataset validation now requires a manifest with final per-institution balances; regenerate older datasets. `liquiditygraph.features.features` computes reference trailing features and `training_rows` adds future stress labels for bounded Python workloads. The FRED CSV parser is fixture-tested; live public-data ingestion and availability-aware joins remain pending.

## Synthetic ML baseline

Run `uv run --locked python -m liquiditygraph train --seed 42 --output artifacts/baseline`, then `uv run --locked python -m liquiditygraph evaluate --model artifacts/baseline --trusted-local-artifact`. Evaluation regenerates the frozen synthetic dataset and verifies its checksum. Only use artifacts you created and trust: pickle loading can execute code, and a checksum alone does not authenticate the author. Generated models and metrics remain ignored under `artifacts/`.

The experiment compares training prevalence, current-stress persistence, scaled logistic regression, and bounded histogram boosting. Entire simulation runs belong to one partition; thresholds use validation data only. Outputs include test metrics, scenario/current-stress subgroups, configuration, feature order, split metadata, and checksums. Synthetic performance establishes software behavior, not real-world financial validity.
