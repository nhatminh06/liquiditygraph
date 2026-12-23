# LiquidityGraph

A planned distributed financial risk intelligence and MLOps platform. M0.0 documents architecture and qualification gates; it deploys no services or models. Public observations, synthetic transactions and simulated exposures remain distinct. No verified interbank exposures or liquidity-event labels are claimed.

- [Agent instructions](AGENTS.md)
- [Roadmap and provisional course requirements](docs/ROADMAP.md)
- [Architecture, decisions, qualification and budgets](docs/ARCHITECTURE.md)

## Python development

Use Python 3.14 and uv. Run `make setup` to install locked dependencies, `make test` for Pytest with the 81% coverage gate, `make lint` for Ruff, `make format` to format code, and `make check` for all local gates. CI runs the same `make check` command on pushes and pull requests.

Next: M1 financial data contracts and baseline. Infrastructure dependencies will be qualified when their implementation begins. Cloud provisioning requires separate authorization.
