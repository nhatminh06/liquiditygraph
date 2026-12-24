# LiquidityGraph

LiquidityGraph is an educational financial liquidity risk intelligence and MLOps platform. It combines synthetic transaction generation, point-in-time features, model experiments, event streaming, online feature materialization and bounded inference. Public observations, synthetic transactions and simulated exposures remain distinct. No verified interbank exposures or liquidity-event labels are claimed.

- [Agent instructions](AGENTS.md)
- [Roadmap and provisional course requirements](docs/ROADMAP.md)
- [Architecture, decisions, qualification and budgets](docs/ARCHITECTURE.md)

## Python development

Use Python 3.14 and uv. Run `make setup`, then `make check` for Ruff lint/format and Pytest with the 81% coverage gate. `make notebooks` runs all four notebooks in fresh kernels. Hosted CI also validates Helm schemas and blocks on container vulnerability findings; it does not publish images or deploy cloud resources.

Python foundations, the synthetic financial and ML lifecycle, local streaming components, Airflow workflows, Terraform preparation and offline Helm packaging have implementation evidence described in the roadmap. Local qualification does not establish production readiness or GCP deployment readiness.

## Repository map

- `liquiditygraph/`: data contracts, features, models, APIs, streaming and workflow logic.
- `tests/`: unit, contract and opt-in runtime tests.
- `notebooks/`: exactly four reproducible notebooks.
- `orchestration/`: isolated Airflow project and DAG.
- `streaming/`: Java Flink job and pinned build inputs.
- `charts/liquiditygraph/`: gated offline Kubernetes packaging.
- `infra/terraform/`: bounded GCP infrastructure configuration and mocked tests.
- `docs/`: canonical roadmap and architecture evidence.
- `data/training.jsonl.dvc`: tracked dataset identity; generated data is ignored.

## Synthetic transactions

Run `uv run --locked python -m liquiditygraph generate --institutions 20 --transactions 10000 --seed 42 --scenario normal --output data/transactions.jsonl`, then `uv run --locked python -m liquiditygraph validate --input data/transactions.jsonl`. Amounts and initial liquidity are integer USD cents. Scenarios are `normal`, `pressure` (80% of sends are attempted from institution 000), and `elevated` (five times the event frequency). The start time must include a UTC offset. JSONL output and its manifest are ignored by Git under `data/`.

This is an educational closed-system settlement model: a successful event moves funds between institutions, and insufficient funds rejects the event without changing balances. It is not a banking ledger or regulatory risk model. All records are synthetic and contain no real personal identifiers or verified liquidity-event labels.

Independent dataset validation now requires a manifest with final per-institution balances; regenerate older datasets. `liquiditygraph.features.features` computes reference trailing features and `training_rows` adds future stress labels for bounded Python workloads. The FRED CSV parser is fixture-tested; live public-data ingestion and availability-aware joins remain pending.

## Synthetic ML baseline

Run `uv run --locked python -m liquiditygraph train --seed 42 --output artifacts/baseline`, then `uv run --locked python -m liquiditygraph evaluate --model artifacts/baseline --trusted-local-artifact`. Evaluation regenerates the frozen synthetic dataset and verifies its checksum. Only use artifacts you created and trust: pickle loading can execute code, and a checksum alone does not authenticate the author. Generated models and metrics remain ignored under `artifacts/`.

The experiment compares training prevalence, current-stress persistence, scaled logistic regression, and bounded histogram boosting. Entire simulation runs belong to one partition; thresholds use validation data only. Outputs include test metrics, scenario/current-stress subgroups, configuration, feature order, split metadata, and checksums. DVC identity, MLflow tracking/registration, explicit promotion and exact-version retrieval have local qualification evidence. Synthetic performance establishes software behavior, not real-world financial validity.

## Local lifecycle and notebooks

Run `make notebooks` from the repository root to execute exactly four bounded notebooks sequentially in fresh kernels; outputs remain uncommitted. If host cache locations are read-only, set `MPLCONFIGDIR`, `IPYTHONDIR`, `JUPYTER_DATA_DIR` and `JUPYTER_RUNTIME_DIR` to writable task-local directories. Notebook kernels require localhost sockets.

DVC's transitive serialization uses the maintained `meteorjson[orjson]==3.13.0` compatibility hook. `uv` excludes the original vulnerable orjson distribution. Use `uv sync --locked`; the regression suite verifies both DVC serialization paths and the absence of the original package. Trail of Bits' temporary support ends May 31, 2027; replace this migration before that date.

The four notebooks are `01_eda.ipynb`, `02_preprocessing.ipynb`, `03_modeling.ipynb`, and `04_deployment.ipynb`. They execute in fresh kernels and use bounded synthetic examples. Hosted CI regenerates the qualification dataset and checks its MD5 and byte size against the tracked DVC pointer before notebook execution. This deterministic check is separate from restoring DVC object content from an external remote; no cloud remote is configured for CI.

Generate versioned data with `uv run python -m liquiditygraph dataset --seed 42 --output data/training.jsonl`. Configure your own external local remote using `dvc remote modify --local local url /your/local/storage`, then `dvc push data/training.jsonl.dvc`. Set `DVC_SITE_CACHE_DIR` to a writable directory if needed. The remote path is intentionally uncommitted.

`liquiditygraph.lifecycle.track`, `promote` and `retrieve` provide local SQLite tracking, explicit validation-based alias assignment and exact-version retrieval. Treat the local registry and artifacts as trusted inputs; pickle checksums do not establish provenance against malicious replacement.

For direct DVC-backed fitting, pass the restored file, its trusted expected SHA-256 and DVC pointer to `run_experiment(..., dataset=path, expected_sha256=digest, dvc_identity=pointer)`. This path validates and consumes that file without regenerating rows. Pass the same file to `promote(..., dataset=path)` so validation selection uses the consumed data. `make notebooks` now includes held-out PR/ROC/calibration diagnostics and isolated DVC restoration.

Notebooks 03 and 04 now share an ignored, verified experiment manifest under `artifacts/notebook-lifecycle/`. Either notebook can run first from a fresh kernel; it restores the pinned DVC dataset and creates the experiment only if the manifest is absent. Subsequent execution verifies the dataset, model lineage, exact registered versions and inference parity before reuse. A mismatch fails rather than silently retraining or selecting a new alias.

## Local inference service

Set `LG_REGISTRY` to your trusted registry directory or localhost MLflow URI, `LG_MODEL` to `liquiditygraph-logistic`, and `LG_VERSION` to an explicitly approved immutable version. Then run `uv run --locked uvicorn liquiditygraph.api:app_factory --factory --host 127.0.0.1 --port 8000 --workers 1`. Optional `LG_DOWNLOAD`, `LG_MAX_BATCH`, `LG_MAX_BODY`, and `LG_CONCURRENCY` configure startup download storage and bounded request limits (defaults: artifacts/serving-download, 64 rows, 262144 bytes, four requests).

`/docs` describes the v1 single/batch schemas; `/v1/model` reports exact feature names and pinned identity. `/healthz` is process liveness, `/readyz` requires verified startup qualification, and `/metrics` exposes Prometheus text. Send `{"schema_version":1,"features":{...}}` to `/v1/predict`, or `{"schema_version":1,"rows":[{...}]}` to `/v1/predict/batch`; mappings must contain every flat feature name from the qualified schema. Outputs describe synthetic-model educational stress predictions. Overload returns 503 rather than queueing; keep this unauthenticated service bound to localhost.

## Container candidate (security gate blocked)

Export `.build/requirements.txt` with `uv export --only-group inference --format requirements-txt --output-file .build/requirements.txt`, then stage an explicitly approved MLflow version with `uv run python -m liquiditygraph.bundle --registry REGISTRY --name liquiditygraph-logistic --version VERSION --output .build/model`. Build with `docker build --build-arg REVISION=YOUR_COMMIT -t liquiditygraph-inference:qualification .`.

The bundle originates from the trusted registry; raw training artifacts are not substituted. Runtime needs no MLflow. Run only on localhost with a read-only filesystem, dropped capabilities, no-new-privileges, 1 GB memory, one CPU and a bounded writable /tmp. The M1.5 candidate is blocked by HIGH/CRITICAL scanner findings; do not publish or deploy it as qualified. See the existing architecture document for exact evidence and remaining CI/release gates.


## Local online feature inference

Use the qualified localhost Redis profile with separate materializer and read-only inference credentials. Store client configuration in a mode0600 JSON file containing `connection` (`host`, `port`, `username`, `password`), `simulation_id`, and optional `policy` (`max_age`, `retention`, `max_future`, seconds). Defaults are300s freshness,600s retention and1s clock skew. Do not commit that file or put passwords in CLI arguments.

`uv run --locked python -m liquiditygraph.online --config PRIVATE_WRITER_CONFIG --bootstrap HOST:PORT --topic FEATURE_TOPIC --group CONSUMER_GROUP --limit 10000 --seconds 60` runs bounded materialization and prints explicit outcome counts. Redis failures leave the current Kafka offset uncommitted; deterministic rejections are counted/logged and committed.

For serving, use the existing verified local bundle with `LG_REGISTRY=bundle`, `LG_DOWNLOAD` pointing to that bundle, and `LG_ONLINE_CONFIG` pointing to the private read-only client configuration. Run the existing localhost Uvicorn command above. POST `{"schema_version":1,"institution_id":"institution-000"}` to `/v1/predict/institution`. The process is bound to the configured simulation. Missing, stale, incomplete or unavailable features produce explicit errors; single/batch direct-feature endpoints remain available. See architecture for actual qualification scope, security evidence and measured performance.

## Infrastructure status and limits

Kafka 4.4, Flink 1.20.5 and Redis 7.4 have bounded local runtime qualification evidence. Airflow and MLflow lifecycle behavior is qualified locally with explicit promotion controls. Terraform is validated offline and selects bounded GKE, GCS and Artifact Registry resources; it has not provisioned cloud resources. Helm renders gated development workloads and validates them against pinned local Kubernetes schemas. CI retrieves and hash-checks the pinned validator and schema files. CI performs tests, notebook execution and a blocking vulnerability scan before its local container smoke test; it does not publish images or deploy infrastructure.

Qualified local image IDs are not registry manifest digests. The current inference image has HIGH/CRITICAL findings and remains blocked. Genuine MinIO remains a course requirement with unresolved distribution/security blockers. Spark/Delta runtime qualification, Trino Delta integration, GCS Flink checkpoint recovery, registry publication/provenance, GKE scheduling and production authentication remain incomplete. This project uses synthetic closed-system transactions and does not establish real-world financial prediction validity or production readiness. See [ROADMAP.md](docs/ROADMAP.md) and [ARCHITECTURE.md](docs/ARCHITECTURE.md) for exact milestone evidence and blockers.
