# Architecture (target, unqualified)

```mermaid
flowchart LR
  P[Public observations] --> B[Spark batch]
  S[Synthetic transactions] --> K[Kafka]
  B --> D[Delta Lake on MinIO or GCS]
  K --> F[Flink event-time windows]
  F --> D
  F --> R[Redis online features]
  D --> T[Trino analysis]
  D --> A[Airflow orchestration]
  D --> M[MLflow and DVC lineage]
  M --> API[FastAPI preprocessing and postprocessing]
  R --> API
  API --> KS[KServe and Knative]
  D --> G[Simulated exposure graph]
  G --> C[Rust contagion and Monte Carlo]
  KS --> O[OpenTelemetry Prometheus Grafana Loki Tempo Evidently]
  C --> O
```

Public observations, generated transactions, and simulated institutional relationships carry distinct provenance fields and storage namespaces. Prediction labels require independent evidence before supervised claims. Graph propagation and simulation are scenario tools, not empirical interbank exposure estimates.

## Delivery and operations

GitHub Actions runs lint, tests and a strictly-above-80% coverage gate before building images. Later workflows scan qualified images with Trivy, sign with Cosign, publish immutable digests to Artifact Registry, and promote a digest only after explicit manual approval. Argo CD pulls Helm desired state from `gitops/`, detects drift, reports health, and supports rollback by Git revert. NGINX authentication, RBAC, network policies, HPA and KServe scale-to-zero are future qualification gates. GitOps can later move to a separate repository by preserving chart paths, digest references and Argo CD application sources; repository credentials and promotion policy must be requalified. No deployment controller is installed in M0.0.

## Architecture decisions

### ADR-001: Financial problem definition and scope


#### Context
Institutional liquidity events and exposures are not available as verified labels.

#### Decision
Treat public observations as measured inputs; build scenario-based stress outputs and keep predictive claims conditional on labels.

#### Alternatives
Use proxy labels or claim real contagion prediction.

#### Consequences
Lower claim risk; model validation waits for evidence.

#### Unresolved questions
Which public outcomes can support defensible evaluation?

### ADR-002: Resource-constrained development


#### Context
The target is 16 GB RAM and about 70 GB free disk.

#### Decision
Use isolated profiles, 8 GB container cap and cloud-only large data tests.

#### Alternatives
Run full local stack.

#### Consequences
More staged qualification and slower integration; protects host.

#### Unresolved questions
Which cloud quota will support 110+ GB test?

### ADR-003: GitOps-native continuous delivery


#### Context
Course requires manual deployment authorization.

#### Decision
Use Actions for qualified immutable digests and approved promotion; Argo CD pulls Helm state from monorepo gitops directory.

#### Alternatives
Direct CI cluster deployment or separate GitOps repo now.

#### Consequences
Auditable rollback through Git revert; later repo split requires policy migration.

#### Unresolved questions
Which environment requires approval ownership?

### ADR-004: Batch and streaming architecture


#### Context
Financial event-time data needs replay and historical analysis.

#### Decision
Spark and Delta Lake serve batch; Kafka and Flink serve event-time windows; Airflow orchestrates batch.

#### Alternatives
Single engine for every path.

#### Consequences
Two processing paths require lineage and reconciliation tests.

#### Unresolved questions
What lateness and replay horizons are needed?

### ADR-005: Real versus synthetic financial data


#### Context
Synthetic transactions and exposures can be mistaken for observations.

#### Decision
Separate namespaces and mandatory provenance, generator seed and scenario ID.

#### Alternatives
Mix all records into a common untyped dataset.

#### Consequences
Clearer evaluation boundaries; additional contract checks.

#### Unresolved questions
Which public sources have usable licenses and coverage?

### ADR-006: Cloud deployment and cost boundaries


#### Context
GKE qualification and 110+ GB testing may incur cost.

#### Decision
No cloud provisioning or billing in M0.0; require explicit approved budget before later cloud work.

#### Alternatives
Provision early or emulate all cloud claims locally.

#### Consequences
Cloud acceptance remains pending; cost exposure stays controlled.

#### Unresolved questions
What budget and teardown policy will be approved?

### ADR-007: Dependency and supply-chain qualification


#### Context
Many components have coupled APIs and images.

#### Decision
Pin tested versions and digests only after upstream compatibility review, scan, provenance and runtime tests.

#### Alternatives
Declare a version matrix from memory.

#### Consequences
Slower initial integration; reproducible evidence.

#### Unresolved questions
Which image sources meet provenance policy?

## Dependency qualification

No versions or combinations are qualified in M0.0. For every candidate, capture upstream compatibility documentation, pinned image digest and provenance, license, Trivy vulnerability results, Cosign signature or equivalent provenance, SBOM, and a reproducible runtime test log. Reject candidates with unsupported combinations or unmitigated critical findings.

| Priority | Stack | Compatibility risk | Runtime acceptance test |
|---|---|---|---|
| 1 | Spark, Hadoop, Delta Lake | JVM, Hadoop filesystem connector and Delta protocol alignment | Write and read partitioned Delta table; verify schema evolution and retry |
| 1 | Genuine MinIO | Server image authenticity, S3 API behavior, storage persistence | Upload, restart, checksum download and access-policy denial |
| 2 | Kafka, Flink | Connector versions, event-time watermark semantics | Replay events with late arrivals; verify window and checkpoint recovery |
| 2 | Trino, Delta Lake | Connector and transaction log protocol | Query Spark-produced table and compare row counts |
| 2 | Airflow | Executor, provider and database compatibility | Run retriable DAG with failed task recovery |
| 3 | KServe, Knative, Kubernetes | CRD, ingress and autoscaler compatibility | Cold start, inference, scale-to-zero and authenticated request |
| 3 | Kubeflow Pipelines | SDK and cluster API compatibility | Execute versioned pipeline and trace artifact lineage |
| 3 | Argo CD, Helm | Chart API, CRD sync ordering and drift behavior | Reconcile digest-pinned release; detect drift and Git revert |

Use upstream release notes and compatibility matrices at execution time; record URLs and exact tested digests then. Spark and MinIO are first because earlier CogniFlow work identified them as blockers. No images are pulled here.

## Resource budget

| Gate | Limit | Enforcement |
|---|---:|---|
| Project-attributable local storage | 40 GB | Measure with `du -sh`; stop before limit |
| Target free reserve | 30 GB | Check `df -h` before heavy work |
| Hard stop free reserve | 25 GB | Stop resource-intensive operations |
| Aggregate container memory | 8 GB | Compose profile limits, verify before launching |
| Concurrent heavy profiles | 1 | Run only one of batch, streaming or Kubernetes qualification |
| Initial local data | below 1 GB | Use bounded synthetic samples |
| Large data qualification | 100 MB, 1 GB, 10 GB, 50 GB, 110+ GB | 10 GB and above in cloud only; 110+ GB cloud only |

M0.0 budget: documentation and Git metadata only, no image pulls, cloud resources, datasets or running containers. Existing projects and Docker resources are protected.

## M1.0 financial contracts and settlement

Schema version 1 uses immutable institution and transaction records. Institution fields: stable ID, category, initial liquidity in USD cents, currency. Transaction fields: sequential unique event ID, schema version, timezone-aware timestamp, sender, receiver, positive amount in USD cents, category, settlement outcome, and scenario. Invalid records fail validation. The generator seeds Python's local PRNG, assigns sequential IDs and deterministic timestamps, and emits one JSONL event at a time. The manifest records configuration, seed, counts, byte size, SHA-256, and synthetic provenance. Validation checks contracts, sequential IDs, counts, size, and checksum; replaying the generator is the stronger accounting check. Neither data nor manifest is committed. No real exposure network or verified event label is implied.

The closed-system model starts each institution with configured liquidity. Settlement debits and credits by the same integer amount only when the sender has sufficient funds; otherwise it records `rejected_insufficient_liquidity`. It does not model fees, credit lines, netting, reversals, concurrent settlement, or currencies beyond USD. Pressure changes sender selection, and elevated activity shortens intervals; neither scenario injects funds.

## M1.1 integrity and reference features

Independent replay reconstructs initial balances from manifest configuration and checks ordered sequential IDs, outcomes, nonnegative balances, conservation, final per-institution balances, byte counts and checksum. It requires the manifest; existing M1.0 datasets without final balances must be regenerated. Replay memory grows with institution count. A checksum establishes consistency, not authenticity against an attacker rewriting both files.

The reference feature engine includes events in (prediction timestamp minus window, prediction timestamp], for 60/300/900/3600 seconds. Equal-time events are included together. Rejections count toward activity and rejection ratio but contribute no cash flow. Monetary volumes remain integer cents; utilization, ratios and population standard deviation of signed settled flows use floating point. This reference implementation retains supplied history in memory and is intended for small oracle workloads.

Future labels inspect post-settlement balances in (t,t+900 seconds], with stress below 20% of initial liquidity; incomplete horizons are omitted. Parameters are educational. Future events are excluded from inputs. M1.2 split contract: all training label horizons must end strictly before the first evaluation prediction timestamp, with rows grouped by timestamp.

FRED source contracts use source ID, observation date, unknown availability date, retrieval time, units/currency, source URL, snapshot checksum and explicit fixture provenance; missing values become null. Unknown availability prevents historical feature joins. Official revision semantics: https://fred.stlouisfed.org/docs/api/fred/realtime_period.html and observation format: https://fred.stlouisfed.org/docs/api/fred/series_observations.html . The parser is tested using a fabricated format fixture, not asserted real observations. FDIC research, live retrieval, licensing review and Python 3.14 ML wheel compatibility remain unverified.

### M1.1-R1 qualification

The label task is **future stress presence**, including institutions already below threshold at prediction time; threshold equality is not stress. Right-censoring and the existing chronological split contract still apply. Features consume ordered input through prediction time, maintain cumulative balances and expire a deque at the one-hour boundary. Retained feature state is O(institutions + events in the last hour), while aggregate calculation scans that window per institution. Labels still materialize O(events) history and scan per prediction/institution. This is not yet a scalable full training pipeline. The caller must provide ordered, independently validated events.

`join_context` selects only FRED observations with known availability no later than prediction time, preferring the newest observation and available vintage. Unknown/missing observations yield null. It rejects FDIC IDs without an explicit institution mapping; synthetic institutions have no such mapping. Tests prove later publication revisions cannot change earlier context.

Genuine snapshots retrieved 2026-12-23 UTC (kept outside Git): FRED DGS10, 2026-01-02 through 2026-01-09, percent, 119 bytes, SHA-256 `4191ea6cdd92c5ada04538e983777b8cf98ba68fb399ccaa84acb66a1143c25e`, URL https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS10&cosd=2026-01-01&coed=2026-01-10 ; retrieval 21:40:01.704815 UTC. FDIC financial record CERT 10002, reporting date 1984-03-31, ASSET 27693 (unit interpretation pending field-dictionary verification), 304 bytes, SHA-256 `c012184fdaa9e0e796892d34199eee29fcf7d312ad81e946d985b0dcb16b3f34`, URL https://api.fdic.gov/banks/financials?limit=1&fields=CERT,REPDTE,ASSET&format=json ; retrieval 21:40:02.716710 UTC. Neither snapshot proves historical publication availability; exclude from historical joins. FDIC API documentation: https://api.fdic.gov/banks/docs . Live FDIC normalization remains pending; fabricated parser fixtures remain explicitly labeled.

PyPI release metadata on 2026-12-23 lists NumPy 2.5.5 (Python >=3.12), scikit-learn 1.10.0 (>=3.12), PyArrow 27.0.0 (>=3.11), all with cp314 Linux x86_64 manylinux wheels. Sources: https://pypi.org/pypi/numpy/json , https://pypi.org/pypi/scikit-learn/json , https://pypi.org/pypi/pyarrow/json . Retain Python 3.14; M1.2 needs only NumPy and scikit-learn plus resolved transitive dependencies. No ML packages installed or runtime-qualified; pandas is unnecessary and PyArrow deferred.

## M1.2 synthetic ML baseline

Freeze 12 independent seeds per scenario across normal, pressure and elevated activity. Each run has five institutions, initial 1000 cents, maximum payment 100 cents, 40 minute-spaced prediction times and sufficient events for a complete 900-second future horizon. The earlier fixed 50 rows came from ten timestamps times five institutions; transaction count alone never expands prediction sampling. The default now yields 7200 rows. Run index modulo five assigns indices 0/1/2 to training, 3 to validation, 4 to test; seeds and assignments are fixed before fitting. Whole-run separation avoids cross-partition horizon overlap; overlapping horizons within a run remain correlated.

Predictors are an explicit ordered allowlist of current liquidity/utilization and trailing window aggregates. IDs, timestamps, seed, scenario and labels are metadata only. StandardScaler fits within the training-only logistic pipeline. Histogram boosting has 40 iterations, depth 3 and seven leaves. Numerical thread pools are limited to one. Validation selects F1 thresholds from a fixed 0.1–0.9 grid; test results never select settings. No post-hoc calibration is fitted; Brier score measures probability error. Average precision is sklearn's non-interpolated average_precision_score, not trapezoidal PR-AUC. Single-class subsets return null ranking and balanced-accuracy metrics.

Persistence predicts current stress (utilization >0.8); the task remains future stress presence, including existing stress. Artifacts contain trusted-local pickle models and one JSON metadata file with feature schema, run assignments, counts, dataset/model SHA-256, metrics, thresholds and configuration. Explicit trust and checksum verification precede deserialization. This does not defend against a malicious party replacing both files; never load uploaded or untrusted artifacts. Runtime package compatibility is locked in uv.lock. Matrix validation rejects missing, non-finite and misordered features. Scientific runtime imports and fitting work on Python 3.14.10.

## M1.3 local lifecycle (partial qualification)

Minimal notebook runtime: nbclient/ipykernel, no JupyterLab. MLflow-skinny plus SQLAlchemy/Alembic uses SQLite and local artifact storage directly, with no network tracking service. Four runs track the existing baseline models and retain their full experiment metadata. The two learned models are registered as candidate versions; explicit `promote` chooses by validation F1 and assigns champion/challenger aliases. Exact version retrieval verifies the registry digest, metadata digest and feature schema before trusted-local pickle loading. A new client/process reopens persistent SQLite state.

DVC tracks 7200 synthetic training rows in data/training.jsonl; its Git pointer contains MD5 `273d71200441a40511ed6255e1c34454`, size 6790573. SHA-256 is `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`. The CLI freezes seed 42 and the existing M1.2 configuration; rows preserve run partitions, scenario and synthetic provenance. Local remote location belongs in ignored config.local. Data regeneration and isolated DVC retrieval matched bytes. Independent settlement validation remains demonstrated on transaction JSONL, not reconstructed from the feature dataset.

The four notebooks execute independently but currently provide limited educational demonstrations. Comprehensive EDA, PR/ROC/calibration plots, explicit DVC assertions inside preprocessing, and approved-version discovery inside deployment remain incomplete. The training function regenerates data rather than consuming the DVC-restored file: the identities are recorded, but an end-to-end binding assertion is still needed. MLflow records metadata and registry versions, but standard MLflow flavor packaging and future authenticated CI retrieval remain pending. No network tracking server restart was tested; persistence was tested by terminating/restarting client processes.

### M1.3-R1 qualification update

`run_experiment` accepts an explicit restored dataset, expected SHA-256 and DVC pointer identity. This path never calls build_dataset; it verifies bytes, numeric feature schema, synthetic provenance, binary labels, temporal ordering and whole-run partition isolation before fitting. Missing data or identity fails explicitly. Tracking records the actual consumed identity rather than reading an unrelated workspace pointer. Promotion of consumed-data models requires the same checksummed validation dataset. Legacy generated-data experiments remain supported.

An actual localhost MLflow server restart was executed on port 5199 with an isolated SQLite backend under a task-specific temporary directory: record experiment 1 and logistic/histogram version 1, terminate server, restart against identical storage, retrieve logistic version 1 and verify artifact integrity, terminate server. Flask, Flask-CORS and Gunicorn were the minimal added server dependencies; no network service remains running. This qualifies local persistence only, not authenticated CI retrieval. Checksums still require trusted registry provenance.

Expanded notebooks render EDA liquidity/transaction plots and held-out PR, ROC, confusion and calibration plots; preprocessing restores and validates DVC data. Modeling inspects the six missed normal-scenario positives without retuning. Sequential fresh-kernel execution times were 6.323/2.002/10.795/5.941 seconds, total 25.080 seconds, peak sampled aggregate process-tree RSS 434679808 bytes. No executed outputs are committed. Dataset identity remains SHA-256 2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88.

### M1.3-R2 acceptance closure

This qualification supersedes the remaining R1 lifecycle gaps. Required model metadata and feature-schema identity are checked before deserialization; missing consumed-dataset identity fails explicitly. Promotion validates both registered candidate statuses and matching artifact identities before any alias mutation. Focused rejection tests prevent unsafe fitting, promotion and loading.

Notebooks 03 and 04 use `notebook_experiment` and one ignored `artifacts/notebook-lifecycle/experiment.json`. Standalone execution creates the same frozen DVC-restored experiment if absent; sequential execution verifies and reuses it. The helper checks the pinned dataset SHA-256, DVC pointer, consumed lineage, partition schema, experiment/run identity, exact versions, model checksum and prediction parity. Model versions come from the manifest, never mutable aliases or hardcoded numbers. Existing plots and diagnostic analyses are preserved. The manifest and registry are trusted local inputs, not an authenticated distribution channel.

The final implementation passed actual localhost HTTP proxy qualification: DVC-restored 7200 rows -> direct fit -> tracking experiment 1 -> logistic/histogram version 1 -> server stop/restart with identical SQLite/artifact stores -> exact-version HTTP artifact download -> checksum verification and bit-for-bit equality of all 1200 logistic test probabilities. Artifact SHA-256: 6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949. Both server instances were stopped. No implementation changed after this qualification.

Fresh-kernel sequential notebook times: EDA 5.157 s (two plots), preprocessing 1.978 s, modeling 5.366 s (four plots), deployment 4.934 s. Total 17.447 s; sampled aggregate process-tree peak 441270272 bytes. Deployment also passed standalone before the sequence. Forty-five tests passed at 92.35% coverage. Project size grew about 15 MiB in R2; dependencies were unchanged. Existing synthetic-data, local-trust and bounded-workload limitations remain.


## M1.4 local API qualification

`liquiditygraph.api:create_app` loads one explicit model name/version from a trusted configured registry during lifespan startup. Checksum, canonical feature order, required metadata, consumed dataset lineage against MLflow run tags, horizon and validation-selected threshold must agree. Failure leaves readiness false and inference unavailable; health remains process liveness. Once loaded, requests never contact MLflow or follow aliases. Qualification used logistic version 1 and serving continued after the tracking server stopped.

API v1: GET /healthz, /readyz, /v1/model; POST /v1/predict and /v1/predict/batch; GET /metrics and automatic /openapi.json. Single request: schema_version=1 and features mapping with exactly the flat SCHEMA names; batch replaces features with rows. Strict finite numeric values, established nonnegative liquidity/volumes/count/volatility and rejection ratios in [0,1] are enforced. Missing/extra fields fail; utilization and net flows may be signed. No missing-value imputation. Responses return probability, classification, approved threshold, immutable model identity, horizon, generated request ID and synthetic-model provenance. No real-world banking-risk validity is implied.

Defaults: one Uvicorn worker, 64 rows/batch, 262144 body bytes, four admitted prediction requests, one numerical thread. Admission covers body processing through inference and fails immediately with 503 when saturated, avoiding an application inference queue. Body chunks are bounded before JSON parsing; oversized bodies/batches return 413, validation errors 422, unavailable models 503, unexpected failures sanitized 500. CPU inference runs in the threadpool; shared fitted models are read-only. `preprocess` and `postprocess` are reusable outside request handling. A later KServe integration can replace the local probability call between them while preserving API schemas; no remote backend or manifests exist now.

Structured JSON logs include request ID, bounded endpoint, status, duration, version, batch size and error category, without payloads or paths. Per-app Prometheus registries expose request counts/latency, inference latency/failures, prediction count, in-flight and readiness gauges; request IDs are never metric labels. Keep unauthenticated access localhost-only until NGINX/authenticated deployment qualification. Slow-client timeouts and upstream connection/rate limits remain deployment concerns; the current gate bounds admitted prediction work only.

Runtime qualified: FastAPI 0.168.4, Pydantic 2.14.4, Uvicorn 0.58.0, HTTPX 0.29.0 and prometheus-client 0.27.0 on Python 3.14.10, installed from wheels (universal wheels plus Linux amd64 Pydantic core). TestClient emits a Starlette HTTPX deprecation warning; runtime tests pass, and no extra HTTPX2 dependency was introduced.

Final bounded trials used 64 requests per combination after three warmups, localhost one-worker logistic inference and four admission slots. Latencies include all HTTP outcomes. Rejections at concurrency above four are recorded explicitly, not omitted from throughput. These short laptop trials do not estimate production capacity.

| Batch | Concurrency | Successful requests/s | Predictions/s | P50/P95/P99 ms | Error rate | Server CPU seconds |
|---|---|---|---|---|---|---|
| 1 | 1 | 632.5 | 632.5 | 1.54/1.88/2.15 | 0.00% | 0.07 |
| 1 | 4 | 847.4 | 847.4 | 4.55/5.84/6.17 | 0.00% | 0.07 |
| 1 | 8 | 552.7 | 552.7 | 2.49/9.94/10.88 | 65.62% | 0.04 |
| 1 | 16 | 395.4 | 395.4 | 4.99/15.79/20.64 | 78.12% | 0.03 |
| 16 | 1 | 489.5 | 7832.1 | 1.96/2.46/2.59 | 0.00% | 0.10 |
| 16 | 4 | 597.7 | 9562.5 | 6.91/8.68/9.47 | 0.00% | 0.10 |
| 16 | 8 | 422.9 | 6766.0 | 3.16/12.92/13.32 | 65.62% | 0.05 |
| 16 | 16 | 451.7 | 7227.3 | 10.34/23.60/28.53 | 59.38% | 0.05 |
| 64 | 1 | 274.2 | 17547.7 | 3.44/4.59/5.78 | 0.00% | 0.17 |
| 64 | 4 | 325.9 | 20856.0 | 12.44/15.19/16.12 | 0.00% | 0.17 |
| 64 | 8 | 280.9 | 17974.6 | 5.37/20.65/22.48 | 64.06% | 0.09 |
| 64 | 16 | 284.2 | 18190.6 | 14.75/29.52/35.34 | 64.06% | 0.08 |

Final HTTP qualification verified single and batch 16/64 probability parity within 1e-14, classifications at the recorded threshold and inference after MLflow shutdown. Aggregate peak client/server/MLflow process-tree RSS was 1106886656 bytes, below 2 GiB. All qualification processes were stopped. Fifty-five tests pass with 93.20% coverage. Four notebook regressions passed in 5.750/1.918/5.333/4.918 seconds, total 17.933 seconds and 441167872-byte process-tree peak, preserving two EDA and four modeling plots. Generated stores/logs remain outside Git.


## M1.5 container candidate (PARTIAL; release blocked)

Docker daemon 29.10.1 and Buildx 0.39.1 were available only through authorized escalation. Existing CogniFlow kind container and all unrelated resources were protected. Inference uses a uv inference dependency group exported with hashes from the same uv.lock; registry imports are lazy. The group excludes DVC, MLflow, notebooks, Matplotlib and test tools. scikit-learn retains its mandatory transitive dependencies; the package's training modules remain present but no training framework/tooling is installed. Scientific wheels were used without source builds.

Base candidate is official Python 3.14.10 slim Bookworm Linux amd64, manifest digest sha256:59f6892d5620527923071f2ae8c374f90a9208728b70ff6e72e80d75ae2dc8ff. Bookworm 12.15 image built successfully but is not security-qualified. Final image liquiditygraph-inference:m1.5 identity sha256:740923a6b7bf0ce02ea12bb75638a3af8c2a9349ca0b5eaa6a242d1a51360046, size 568130916 bytes. Dependencies installed in 14.5 seconds; total wall build duration was not measured. Source revision label identifies M1.4 baseline; final commit rebuild remains pending security remediation.

`python -m liquiditygraph.bundle --registry REGISTRY --name liquiditygraph-logistic --version VERSION --output .build/model` retrieves only an explicit immutable MLflow version, verifies registry artifact/metadata/schema and actual consumed dataset identity, then stages only three files. Credentials are never Docker build arguments. Bundle trust is rooted in the trusted registry/build process; checksums are not authentication. This candidate used logistic version 1, run 5a2c60a988fb45c5b93ab065784a9805 and model checksum 6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949. Dataset checksum remains 2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88. Runtime starts with LG_REGISTRY=bundle and performs no registry retrieval; it needs neither training directory nor MLflow.

Hardened qualification: UID/GID 10001, read-only root, capabilities ALL dropped, no-new-privileges, 1 GiB memory, one CPU, 64 PID cap, 32 MiB temporary /tmp, localhost port 18085. Health/readiness, model metadata, 16-row parity (1e-14 tolerance), invalid input rejection and Prometheus metrics passed. Graceful stop logs and restart startup succeeded. Idle memory measured 111.4 MiB; peak/CPU/startup-duration measurements remain incomplete. Thirty-two sequential single requests achieved 592.3 requests/s, P50/P95/P99 1.550/2.213/2.439 ms; this is short laptop evidence only. Only the milestone-owned container was stopped/removed.

Trivy 0.77.0 generated a 262 KiB CycloneDX SBOM and completed vulnerability scanning. Result: 42 HIGH, 2 CRITICAL findings. No exceptions, suppressions, signing or zero-vulnerability claim. The first DB download exhausted /tmp; a project-owned scanner cache then succeeded and consumed 1.9 GiB. Together with image/build growth this reaches/exceeds the approximate 3 GiB incremental target; further heavy operations stopped. Next remediation must first select supported fixed base/packages within an explicitly reviewed storage plan. Exact scanner findings (package/version/fix) follow:

```text
HIGH CVE-2026-53613 bsdutils 1:2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2026-91094 dpkg 1.21.23 fix=none
HIGH CVE-2026-41992 gzip 1.12-1 fix=none
HIGH CVE-2026-54369 libacl1 2.3.1-3 fix=none
HIGH CVE-2026-53613 libblkid1 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2026-136270 libc-bin 2.36-9+deb12u14 fix=2.36-9+deb12u15
HIGH CVE-2026-146838 libc-bin 2.36-9+deb12u14 fix=none
HIGH CVE-2026-136270 libc6 2.36-9+deb12u14 fix=2.36-9+deb12u15
HIGH CVE-2026-146838 libc6 2.36-9+deb12u14 fix=none
HIGH CVE-2026-53613 libmount1 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2025-69720 libncursesw6 6.4-4 fix=none
HIGH CVE-2025-6020 libpam-modules 1.5.2-6+deb12u2 fix=1.5.2-6+deb12u3
HIGH CVE-2025-6020 libpam-modules-bin 1.5.2-6+deb12u2 fix=1.5.2-6+deb12u3
HIGH CVE-2025-6020 libpam-runtime 1.5.2-6+deb12u2 fix=1.5.2-6+deb12u3
HIGH CVE-2025-6020 libpam0g 1.5.2-6+deb12u2 fix=1.5.2-6+deb12u3
HIGH CVE-2026-53613 libsmartcols1 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
CRITICAL CVE-2025-7458 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-11822 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-11824 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-119373 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-119379 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-119586 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-154739 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-154740 libsqlite3-0 3.40.1-2+deb12u2 fix=none
HIGH CVE-2026-16742 libsystemd0 252.39-1~deb12u2 fix=none
HIGH CVE-2025-69720 libtinfo6 6.4-4 fix=none
HIGH CVE-2026-16742 libudev1 252.39-1~deb12u2 fix=none
HIGH CVE-2026-53613 libuuid1 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2026-124851 libzstd1 1.5.4+dfsg2-5 fix=1.5.4+dfsg2-5+deb12u1
HIGH CVE-2026-150246 login 1:4.13+dfsg1-1+deb12u2 fix=1:4.13.1+dfsg1-0+deb12u1
HIGH CVE-2026-53613 mount 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2025-69720 ncurses-base 6.4-4 fix=none
HIGH CVE-2025-69720 ncurses-bin 6.4-4 fix=none
HIGH CVE-2026-150246 passwd 1:4.13+dfsg1-1+deb12u2 fix=1:4.13.1+dfsg1-0+deb12u1
HIGH CVE-2026-9538 perl-base 5.36.0-7+deb12u4 fix=none
HIGH CVE-2026-53613 util-linux 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
HIGH CVE-2026-53613 util-linux-extra 2.38.1-5+deb12u3 fix=2.38.1-5+deb12u4
CRITICAL CVE-2023-45853 zlib1g 1:1.2.13.dfsg-1 fix=none
HIGH CVE-2026-85091 zlib1g 1:1.2.13.dfsg-1 fix=1:1.2.13.dfsg-1+deb12u1
HIGH CVE-2026-114613 msgpack 1.1.2 fix=1.2.3
HIGH GHSA-6v7p-g79w-8964 msgpack 1.1.2 fix=1.2.1
HIGH CVE-2025-47273 setuptools 70.3.0 fix=78.1.1
HIGH CVE-2026-97687 urllib3 2.7.0 fix=2.8.0
HIGH CVE-2026-97689 urllib3 2.7.0 fix=2.8.0
```

CI uses least-privilege contents:read, immutable upstream checkout/setup-uv commits, test-before-build ordering, notebook/lifecycle qualification, explicit model-bundle staging, image scan gate and hardened smoke test. YAML parsed locally; hosted CI was not triggered. Installed Trivy is required and absent-scanner fails closed; scanner provisioning on hosted runners is not yet implemented. The qualification model is not a release approval. Explicit approved-release input is reserved only; authenticated immutable release retrieval, automatic-version avoidance and full container inference CI remain pending. Never publish on this workflow. Future delivery contract remains verified immutable image digest plus model/dataset/scan identity -> separately authorized registry publication -> manually approved GitOps digest change -> Argo CD reconciliation. CI performs no direct Kubernetes deployment.


### M1.5-R1 bounded remediation (PARTIAL)

Storage preflight: 80 GiB free workspace, 1.5 GiB free /tmp; existing project-owned scanner DB reused (Trivy 0.77.0, database UpdatedAt 2026-12-23T19:14:37.767191551Z, NextUpdate 2026-12-24T19:14:37.767191151Z). Baseline image and all CogniFlow/research resources preserved. No Docker pruning or shared cache deletion. Baseline HIGH/CRITICAL findings originate in Debian base libraries/utilities and bundled pip dependency metadata; importlib inspection found only pip installed, not top-level msgpack/setuptools/urllib3. Raw SBOM-attributed findings are retained; none were suppressed as false positives. Application inference lock has no direct dependency path to those pip-vendored packages. Removing unused pip from the final image eliminates the Python findings in the alternative scan.

Both CRITICAL advisories investigated using authoritative vendor evidence: https://security-tracker.debian.org/tracker/CVE-2025-7458 identifies SQLite Bookworm vulnerable and Trixie fixed; https://security-tracker.debian.org/tracker/CVE-2023-45853 notes the Bookworm minizip build nuance and Trixie fixed. Scanner and vendor notes are preserved without granting an exception.

Existing Bookworm base tag still resolves to the prior digest; multiple unfixed OS findings prevent a simple package update from establishing zero HIGH/CRITICAL. One alternative candidate only was built: Python 3.14.10 slim Trixie amd64 sha256:080b4f1282edb604b21e61dfca35d1d215ed6cd1c17de27ccfc34e6fadc4ee49, supported apt security updates and removal of unused pip. No source-built OS/Python or additional candidate loops. Candidate image sha256:7896f218d73163ae8fff7bce28cdb7960f99c6b3f89f4301cc753ec3bf00f9a3, 603394527 bytes. Result: 53 HIGH, zero CRITICAL, all OS packages, no listed fixes. This is not security-qualified. The Dockerfile describes this blocked candidate, not an approved release. Apt update resolution is captured in image identity/SBOM but not reproducible against a frozen Debian snapshot.

| Candidate | Size bytes | HIGH | CRITICAL | Decision |
|---|---:|---:|---:|---|
| M1.5 Bookworm baseline | 568130916 | 42 | 2 | Preserve; blocked |
| R1 Trixie updated, no pip | 603394527 | 53 | 0 | Blocked; stop candidates |

Docker image storage grew about 0.61 GB and build-cache storage about 0.91 GB, exceeding the 1 GB incremental target. Heavy operations stopped, with 79 GiB workspace free. No security-qualified candidate exists, so hardened runtime/resource/corruption acceptance was not claimed or repeated for this replacement. Final source changes for bundle identity configuration and HTTPS registry handling occurred after this candidate build; a rebuilt/scanned image is still required. Build duration and complete startup/peak-memory/CPU workload measurements remain unqualified.

Candidate CycloneDX SBOM SHA-256: 3e18696494d87f4325e780f217ede6c91fe8c4020d58fd90c5fc5d100074eebf. Scan/SBOM/cache remain ignored under .build. Root-cause attribution below groups every original finding by installed package/version, fixed version and dependency origin; vendor links use Debian source tracking or the scanner's primary advisory. No finding has been ignored.

| Origin/package/version | CVE/advisory | Fixed version | Advisory |
|---|---|---|---|
| os-pkgs: bsdutils 1:2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: dpkg 1.21.23 | CVE-2026-91094 | not listed | https://avd.aquasec.com/nvd/cve-2026-91094 |
| os-pkgs: gzip 1.12-1 | CVE-2026-41992 | not listed | https://avd.aquasec.com/nvd/cve-2026-41992 |
| os-pkgs: libacl1 2.3.1-3 | CVE-2026-54369 | not listed | https://avd.aquasec.com/nvd/cve-2026-54369 |
| os-pkgs: libblkid1 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: libc-bin 2.36-9+deb12u14 | CVE-2026-136270 | 2.36-9+deb12u15 | https://avd.aquasec.com/nvd/cve-2026-136270 |
| os-pkgs: libc-bin 2.36-9+deb12u14 | CVE-2026-146838 | not listed | https://avd.aquasec.com/nvd/cve-2026-146838 |
| os-pkgs: libc6 2.36-9+deb12u14 | CVE-2026-136270 | 2.36-9+deb12u15 | https://avd.aquasec.com/nvd/cve-2026-136270 |
| os-pkgs: libc6 2.36-9+deb12u14 | CVE-2026-146838 | not listed | https://avd.aquasec.com/nvd/cve-2026-146838 |
| os-pkgs: libmount1 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: libncursesw6 6.4-4 | CVE-2025-69720 | not listed | https://avd.aquasec.com/nvd/cve-2025-69720 |
| os-pkgs: libpam-modules 1.5.2-6+deb12u2 | CVE-2025-6020 | 1.5.2-6+deb12u3 | https://avd.aquasec.com/nvd/cve-2025-6020 |
| os-pkgs: libpam-modules-bin 1.5.2-6+deb12u2 | CVE-2025-6020 | 1.5.2-6+deb12u3 | https://avd.aquasec.com/nvd/cve-2025-6020 |
| os-pkgs: libpam-runtime 1.5.2-6+deb12u2 | CVE-2025-6020 | 1.5.2-6+deb12u3 | https://avd.aquasec.com/nvd/cve-2025-6020 |
| os-pkgs: libpam0g 1.5.2-6+deb12u2 | CVE-2025-6020 | 1.5.2-6+deb12u3 | https://avd.aquasec.com/nvd/cve-2025-6020 |
| os-pkgs: libsmartcols1 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2025-7458 | not listed | https://avd.aquasec.com/nvd/cve-2025-7458 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-11822 | not listed | https://avd.aquasec.com/nvd/cve-2026-11822 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-11824 | not listed | https://avd.aquasec.com/nvd/cve-2026-11824 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-119373 | not listed | https://avd.aquasec.com/nvd/cve-2026-119373 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-119379 | not listed | https://avd.aquasec.com/nvd/cve-2026-119379 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-119586 | not listed | https://avd.aquasec.com/nvd/cve-2026-119586 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-154739 | not listed | https://avd.aquasec.com/nvd/cve-2026-154739 |
| os-pkgs: libsqlite3-0 3.40.1-2+deb12u2 | CVE-2026-154740 | not listed | https://avd.aquasec.com/nvd/cve-2026-154740 |
| os-pkgs: libsystemd0 252.39-1~deb12u2 | CVE-2026-16742 | not listed | https://avd.aquasec.com/nvd/cve-2026-16742 |
| os-pkgs: libtinfo6 6.4-4 | CVE-2025-69720 | not listed | https://avd.aquasec.com/nvd/cve-2025-69720 |
| os-pkgs: libudev1 252.39-1~deb12u2 | CVE-2026-16742 | not listed | https://avd.aquasec.com/nvd/cve-2026-16742 |
| os-pkgs: libuuid1 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: libzstd1 1.5.4+dfsg2-5 | CVE-2026-124851 | 1.5.4+dfsg2-5+deb12u1 | https://avd.aquasec.com/nvd/cve-2026-124851 |
| os-pkgs: login 1:4.13+dfsg1-1+deb12u2 | CVE-2026-150246 | 1:4.13.1+dfsg1-0+deb12u1 | https://avd.aquasec.com/nvd/cve-2026-150246 |
| os-pkgs: mount 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: ncurses-base 6.4-4 | CVE-2025-69720 | not listed | https://avd.aquasec.com/nvd/cve-2025-69720 |
| os-pkgs: ncurses-bin 6.4-4 | CVE-2025-69720 | not listed | https://avd.aquasec.com/nvd/cve-2025-69720 |
| os-pkgs: passwd 1:4.13+dfsg1-1+deb12u2 | CVE-2026-150246 | 1:4.13.1+dfsg1-0+deb12u1 | https://avd.aquasec.com/nvd/cve-2026-150246 |
| os-pkgs: perl-base 5.36.0-7+deb12u4 | CVE-2026-9538 | not listed | https://avd.aquasec.com/nvd/cve-2026-9538 |
| os-pkgs: util-linux 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: util-linux-extra 2.38.1-5+deb12u3 | CVE-2026-53613 | 2.38.1-5+deb12u4 | https://avd.aquasec.com/nvd/cve-2026-53613 |
| os-pkgs: zlib1g 1:1.2.13.dfsg-1 | CVE-2023-45853 | not listed | https://avd.aquasec.com/nvd/cve-2023-45853 |
| os-pkgs: zlib1g 1:1.2.13.dfsg-1 | CVE-2026-85091 | 1:1.2.13.dfsg-1+deb12u1 | https://avd.aquasec.com/nvd/cve-2026-85091 |
| lang-pkgs: msgpack 1.1.2 | CVE-2026-114613 | 1.2.3 | https://avd.aquasec.com/nvd/cve-2026-114613 |
| lang-pkgs: msgpack 1.1.2 | GHSA-6v7p-g79w-8964 | 1.2.1 | https://github.com/advisories/GHSA-6v7p-g79w-8964 |
| lang-pkgs: setuptools 70.3.0 | CVE-2025-47273 | 78.1.1 | https://avd.aquasec.com/nvd/cve-2025-47273 |
| lang-pkgs: urllib3 2.7.0 | CVE-2026-97687 | 2.8.0 | https://avd.aquasec.com/nvd/cve-2026-97687 |
| lang-pkgs: urllib3 2.7.0 | CVE-2026-97689 | 2.8.0 | https://avd.aquasec.com/nvd/cve-2026-97689 |

Remaining candidate findings grouped by advisory and installed package/version (all HIGH; no fixed version listed):

- CVE-2026-76642: bsdutils=1:2.41.5-0+deb13u1, libblkid1=2.41.5-0+deb13u1, liblastlog2-2=2.41.5-0+deb13u1, libmount1=2.41.5-0+deb13u1, libsmartcols1=2.41.5-0+deb13u1, libuuid1=2.41.5-0+deb13u1, login=1:4.16.0-2+really2.41.5-0+deb13u1, mount=2.41.5-0+deb13u1, util-linux=2.41.5-0+deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-76642
- CVE-2026-78408: bsdutils=1:2.41.5-0+deb13u1, libblkid1=2.41.5-0+deb13u1, liblastlog2-2=2.41.5-0+deb13u1, libmount1=2.41.5-0+deb13u1, libsmartcols1=2.41.5-0+deb13u1, libuuid1=2.41.5-0+deb13u1, login=1:4.16.0-2+really2.41.5-0+deb13u1, mount=2.41.5-0+deb13u1, util-linux=2.41.5-0+deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-78408
- CVE-2026-78409: bsdutils=1:2.41.5-0+deb13u1, libblkid1=2.41.5-0+deb13u1, liblastlog2-2=2.41.5-0+deb13u1, libmount1=2.41.5-0+deb13u1, libsmartcols1=2.41.5-0+deb13u1, libuuid1=2.41.5-0+deb13u1, login=1:4.16.0-2+really2.41.5-0+deb13u1, mount=2.41.5-0+deb13u1, util-linux=2.41.5-0+deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-78409
- CVE-2026-78410: bsdutils=1:2.41.5-0+deb13u1, libblkid1=2.41.5-0+deb13u1, liblastlog2-2=2.41.5-0+deb13u1, libmount1=2.41.5-0+deb13u1, libsmartcols1=2.41.5-0+deb13u1, libuuid1=2.41.5-0+deb13u1, login=1:4.16.0-2+really2.41.5-0+deb13u1, mount=2.41.5-0+deb13u1, util-linux=2.41.5-0+deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-78410
- CVE-2026-91094: dpkg=1.22.22; https://security-tracker.debian.org/tracker/CVE-2026-91094
- CVE-2026-54369: libacl1=2.3.2-2+b1; https://security-tracker.debian.org/tracker/CVE-2026-54369
- CVE-2026-146838: libc-bin=2.41-12+deb13u6, libc6=2.41-12+deb13u6; https://security-tracker.debian.org/tracker/CVE-2026-146838
- CVE-2025-69720: libncursesw6=6.5+20250216-2, libtinfo6=6.5+20250216-2, ncurses-base=6.5+20250216-2, ncurses-bin=6.5+20250216-2; https://security-tracker.debian.org/tracker/CVE-2025-69720
- CVE-2026-119373: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-119373
- CVE-2026-119374: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-119374
- CVE-2026-119379: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-119379
- CVE-2026-119586: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-119586
- CVE-2026-154739: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-154739
- CVE-2026-154740: libsqlite3-0=3.46.1-7+deb13u2; https://security-tracker.debian.org/tracker/CVE-2026-154740
- CVE-2026-16742: libsystemd0=257.13-1~deb13u1, libudev1=257.13-1~deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-16742
- CVE-2026-9538: perl-base=5.40.1-6+deb13u1; https://security-tracker.debian.org/tracker/CVE-2026-9538

CI provisioning now downloads official Trivy 0.77.0 Linux amd64 and verifies pinned SHA-256 c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6 before extraction. The checksum was fetched from the upstream release checksums; archive provisioning was not executed locally again. Existing actions remain immutable SHA-pinned. A bounded reusable container HTTP smoke module checks version, single/batch parity, rejection and metrics. Manual approved-release job requires immutable model inputs, protected approved-release environment and trusted registry/token secrets, depends on qualification, retrieves verified metadata, builds and fails on HIGH/CRITICAL findings. No publishing/deployment step exists. Missing configuration fails closed; no credentials reach build args/layers. HTTPS MLflow roots are supported; container startup takes immutable identity from the verified bundle instead of hardcoded logistic version 1. Qualification aliases remain local experimental selection, not release approval.

CI YAML parsed and guarded job dependencies checked; hosted workflow and release/scanner-provisioning end-to-end execution remain unverified. Independent make check passed 56 tests at 91.52% coverage. Four notebooks passed in 6.403/2.053/5.461/4.905 seconds, total 18.846 seconds, peak process-tree RSS 437092352 bytes. No container services remain from this remediation. Next owner decision: approve additional narrowly scoped remediation storage or wait for supported vendor fixes; no security exception is implied.

## M2.0 Bronze storage interface and runtime boundary

M1.5 security deferral is preserved: Bookworm 42 HIGH/2 CRITICAL; Trixie 53 HIGH/0 CRITICAL with runtime qualification pending. Hosted CI remains unqualified. No security exceptions, security-rejected image execution or publication are authorized. Independent storage development may continue; integrated release readiness is still blocked. Neither inference image was rebuilt or executed in M2.0.

Genuine MinIO investigation evaluated one concrete upstream Community release: RELEASE.2025-10-15T17-29-55Z, source commit prefix 9e49d5e, GNU AGPLv3. Official repository https://github.com/minio/minio is archived (2026-04-25), not actively maintained. Release https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z fixes a service-account/STS session-policy privilege escalation and directs container users to build from source. No maintained, pinned, security-qualified amd64 image or binary distribution was established within this bounded pass. No container candidate was selected, pulled, scanned or executed; no MinIO runtime PASS is claimed. Genuine MinIO remains required; no SeaweedFS/LocalStack substitution. Future owner decision must establish acceptable maintenance, reproducible distribution identity and scan evidence before runtime execution.

`liquiditygraph.storage` uses boto3/botocore 1.45.8 with explicit project environment credentials LG_S3_ACCESS_KEY/LG_S3_SECRET_KEY, path-style S3, connect timeout 3 seconds, read timeout 10 seconds, standard retry mode and three total attempts. Missing credentials fail before client creation; plain HTTP endpoints are restricted to localhost. No default AWS credential discovery, anonymous client, disabled certificate verification, embedded secret or public endpoint is used. HTTPS is supported but TLS, authorization policies and at-rest encryption are not runtime-qualified. Client service metadata confirms conditional PutObject IfNoneMatch support.

Only Bronze is implemented. Bucket names must start liquiditygraph-. Object layout: `bronze/synthetic/schema=1/date=YYYY-MM-DD/sha256=HEX/transactions.jsonl`, with adjacent `.manifest.json`. Upload independently validates the existing generator dataset, confirms synthetic provenance/schema/checksum, streams the file and uses IfNoneMatch=* for both writes. A duplicate/conflict fails rather than replacing bytes. The manifest retains configuration, initial/final balances, schema, seed and provenance. No Silver/Gold buckets or placeholders exist; those tiers await validated batch data and analytical features.

Downloads stream at most 1 MiB per read into a temporary file and publish a new local path only after metadata/digest and bounded manifest checks. Data files must remain below 100 MB and manifests below 1 MB. SHA-256 detects corruption, not malicious replacement of both data and metadata. Data and manifest PUTs are not atomic: interrupted uploads can leave an orphan data object, and a retry intentionally fails closed; recovery policy remains future work. Bucket initialization does not configure anonymous access policies: genuine runtime qualification must demonstrate private-bucket denial with separate credentials. Unit tests simulate AccessDenied and connection failure; they do not establish server access control or persistence.

Mocked lifecycle evidence: generate 20 deterministic events -> upload data and manifest -> list/head -> download byte parity -> duplicate refusal -> data/manifest corruption rejection. No mocks replace the generator or replay logic. Full regression: 61 tests, 91.35% coverage. Runtime persistence/restart/recovery tests are blocked with MinIO. Future Spark/Hadoop S3A requires endpoint/path-style credentials and exact connector/SDK alignment; Delta requires transaction-log atomicity/conditional-write qualification, and Trino native S3 needs endpoint/region/path-style settings plus supported table features. Generic S3 compatibility alone establishes none of those integrations.

Preflight: 79 GiB free disk, 6.5 GiB available RAM; protected CogniFlow kind workload used 2.705 GiB. Existing inference candidates 568/603 MB and ~1.9 GiB project scanner cache were preserved. M2.0 created no containers, images, volumes or caches. Incremental boto3 environment/cache storage is approximately 60 MB, below 1 GB. Baseline project size ~2.6 GiB includes the existing scanner cache; no cleanup or host configuration changes occurred.

## M2.1 Bronze-to-Silver batch foundation (runtime blocked)

Two runtime paths compared within the 20-minute investigation bound. Existing protected image cogniflow-spark:3.5.5-delta-3.3.2 has identity sha256:9f18d58fc659e838087f928517761d01c1129378353627bbef7d6e4199298d8e, size 1621944003 bytes; it was inspected/scanned read-only and never executed or modified. Spark 3.5 line supports Java 8/11/17, Scala 2.12/2.13 and Python 3.8+; official 3.5.8 source POM uses Hadoop 3.3.4. Existing custom image contents were not executed to infer its exact Java/Python/JAR patch versions. Host Java is 21.0.13.1, so a separate supported runtime would be needed for 3.5.

Alternative documentation candidate Spark 4.0.5 / Delta 4.0.1 supports Java 17/21, Scala 2.13 and Python 3.9+; Spark 4.0.5 POM specifies Hadoop 3.4.1. Python 3.14 cloudpickle/runtime compatibility is not established by that broad minimum; no application Python migration occurred. Sources: https://spark.apache.org/docs/3.5.8/ , https://spark.apache.org/docs/4.0.5/ , https://docs.delta.io/releases/ , https://raw.githubusercontent.com/apache/spark/v3.5.8/pom.xml , https://raw.githubusercontent.com/apache/spark/v4.0.5/pom.xml . These establish documented combinations, not security qualification. No new Spark/Delta packages or images downloaded.

Security scan could not finish: Trivy required a 973.15 MiB Java database and its temporary archive exhausted /tmp. No vulnerability counts or clean result can be inferred. The existing general DB was reused; retrying a near-1-GB Java DB expansion plus runtime jars would risk the 1 GB milestone storage target, so runtime qualification stopped. Neither candidate is security-qualified. No rejected or unqualified Spark runtime was executed. M1.5 inference-image and M2.0 MinIO blockers remain unchanged; no MinIO reinvestigation occurred.

`liquiditygraph.batch` provides explicit Spark DDL with BIGINT integer cents, deterministic (timestamp,event_id) deduplication/reconciliation contracts, a Decimal-based independent small-fixture rolling oracle, and deferred Spark/Delta adapters. `reconcile` collapses identical IDs, rejects conflicting payloads, unknown institutions, wrong outcomes and liquidity violations. Tests use manually calculated balances and exact window boundaries including simultaneous rejection and future exclusion; all four windows match the existing Python feature results. Decimal variance is converted to floating point only for standard deviation.

The unexecuted `ingest` adapter validates source checksum/manifest with independent existing replay before reading explicit schema in UTC, reconciles balances and writes one immutable dataset per Delta table using errorifexists. Existing table with the same dataset checksum is a no-op; a different identity is rejected. Source validator requires the original unique sequential event contract, so duplicate-tolerant reconciliation is independently tested but duplicate-bearing Bronze files are currently rejected before ingest. Concurrent identical first writes may raise rather than return a no-op; no overwrite occurs. Delta write/read, history and restart persistence are not qualified. Reconciliation currently materializes the bounded source in driver memory; no scalability claim is made.

`spark_features` defines 60/300/900/3600-second SQL range joins with strict lower and inclusive upper event-time bounds, integer incoming/outgoing/net flows and counts, rejected ratios, population settled-flow volatility, cumulative liquidity and utilization. Equal-time events are included together; rejected attempts count as activity but never cash flow. The SQL adapter is unexecuted, so Python-oracle parity does not establish Spark parity. It accepts prediction_points and initial_balances DataFrames and is intended as a reference batch implementation, not optimized distributed execution.

Future S3A must align hadoop-aws exactly with the selected Hadoop client and use that release's AWS SDK dependency set; no arbitrary SDK replacement or cloud connector is installed. Apache guidance: https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/troubleshooting_s3a.html . Trino compatibility remains protocol/table-feature based, not guaranteed by Spark version; keep optional Delta features disabled until M2.2 qualification. No S3, Trino or distributed services were deployed.

Verification: 63 tests passed, 87.98% coverage, independent reconciliation/dedup/window fixtures passed. All four notebook regressions passed (6.273/1.972/5.459/4.918 s), total 18.626 s, process-tree peak 436256768 bytes. No actual Spark throughput/elapsed/peak-memory or Delta storage metrics exist because runtime was blocked. Workspace remains ~2.6 GiB and 79 GiB free; temporary filesystem ended with 1.4 GiB free after failed scanner download. No unrelated resource cleanup occurred. Scanner temporary growth was not separately isolated, so the incremental storage target is not asserted as qualified.


### M2.1-R1 persistent scanner qualification

Owner-proposed revised limits are applied only to this qualification: persistent scanner cache <=5 GiB, additional JVM qualification storage <=5 GiB, project <=40 GB, Spark process tree <=4 GB, aggregate containers <=8 GB, preferred reserve 30 GB and hard stop below 25 GB. No prior rejected-image execution is authorized by this change. Host mounts, Docker settings and unrelated resources were not changed.

Root cause: workspace/Docker filesystem had 79 GiB free, but /tmp was a separate 7.7 GiB tmpfs with 6.4 GiB used and 1.4 GiB free. The Java DB compressed archive was ~973 MiB and extraction/database plus scan temporary storage exceeded that tmpfs. /tmp had ~1.87 million free inodes (7% inode use), so this was byte-capacity exhaustion, not inode exhaustion. Workspace reports no fixed inode count. The previous scan failure explicitly named /tmp/trivy-*/oci-download-*/javadb.tar.gz. Workspace capacity did not protect /tmp.

Installed Trivy 0.77.0 supports --cache-dir; upstream guidance confirms Unix TMPDIR controls temporary storage: https://trivy.dev/docs/latest/guide/references/troubleshooting/ . `make scan-spark` now uses project-owned .build/trivy and .build/scanner-tmp on the workspace volume. It checks free disk >=25 GiB and existing cache/temp budgets <=5 GiB before scanning. No --skip-java, severity suppression or ignore-unfixed is used. The target completed all analyses and correctly failed with scanner exit 1 / make exit 2 on security findings. Cleanup is Trivy's own temporary-file cleanup only; no unrelated artifacts were deleted.

A current Java DB already existed in the default cache. It was copied read-only to the project cache (reflink where supported), and hashes of source and destination matched. General DB freshness: updated 2026-12-23T19:14:37Z, next update 2026-12-24T19:14:37Z. Java DB: updated 2026-12-22T00:59:44Z, next update 2026-12-25T00:59:44Z. These validity windows covered the scans; automatic updates remain enabled. General DB SHA-256 10a7ba4d87e33963b0210180cd787124f41294c980922a39081a66c39619b432; Java DB SHA-256 24c49b65e3419417b1cf1ec7b1b150edb475cddf4f92718b282de74aa78b8a36. Hash equality establishes copy integrity, not independent publisher authentication.

| Candidate | Immutable identity | Static runtime evidence | HIGH | CRITICAL | Result |
|---|---|---|---:|---:|---|
| Existing protected Spark/Delta | sha256:9f18d58fc659e838087f928517761d01c1129378353627bbef7d6e4199298d8e | Spark 3.5.5, Delta Python package 3.3.2, Scala 2.12.18, Hadoop 3.3.4, image JAVA_VERSION jdk-11.0.26+4; Ubuntu 20.04 | 154 | 5 | Rejected; never executed |
| Single official alternative | apache/spark@sha256:2c76b24fdc1b9e3b20eec48684d2de7d3c5e639e2ab1620ca08f00b1c485d2bf | Spark 4.0.5, Scala 2.13.16, Hadoop 3.4.1; tag specifies Java21/Python3/Ubuntu22.04, exact Java/Python patch and Delta installation not qualified | 1012 | 61 | Rejected; never executed |

The existing candidate completed OS, Java and Python analysis (63 OS findings, 90 Java findings, six Python findings). Trivy also warns Ubuntu 20.04 is out of supported security updates, so detection completeness cannot establish absence of other flaws. The official alternative completed OS and Java analysis (978 OS findings, 95 Java findings); Delta 4.0.1 remains a documented compatibility candidate, not an installed/qualified component. Only one additional candidate was evaluated, via remote-image analysis; no container or new runtime was started. The 20-minute additional investigation limit was respected.

SBOM SHA-256 identities: existing candidate 8622d8abb59898337fbbbf2c66cc4f7b4c9293820f36a8ab5d95e22e6c9b3863; alternative fb3b768571eff2c02ce97531f3eb1cd3a22a0bc627505158b8a418da873ffecb. Complete raw scans and CycloneDX SBOMs remain ignored under .build. Scan identity hashes and critical finding details are preserved below as compact reproducibility evidence.

m21r-spark-scan.json SHA-256 `9b8966312c60db9853b745e291fad23d8655e48780fb2e0d27145faf39b06a90`

- CVE-2026-75595: io.netty:netty-handler 4.1.96.Final (fix: 4.2.17.Final, 4.1.137.Final)
- CVE-2024-47561: org.apache.avro:avro 1.7.7 (fix: 1.11.4)
- CVE-2022-46337: org.apache.derby:derby 10.14.2.0 (fix: 10.14.2.1, 10.16.1.2, 10.15.2.1)
- CVE-2023-44981: org.apache.zookeeper:zookeeper 3.6.3 (fix: 3.7.2, 3.8.3, 3.9.1)
- CVE-2019-10202: org.codehaus.jackson:jackson-mapper-asl 1.9.13 (fix: not listed)

m21r-spark4-scan.json SHA-256 `d13c5d3d4dbfbc42668e7c057dc1426cbefeadb2f1de0d0ab881d263ab0e4aa5`

- CVE-2023-53867: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2024-50286: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2025-37777: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-100026: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-138816: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139112: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139113: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139115: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139150: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139159: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139281: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139316: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139590: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-139801: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143136: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143137: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143201: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143205: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143234: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143253: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143346: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-143490: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-145924: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-146177: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-63825: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-63940: linux-libc-dev 5.15.0-202.212 (fix: 5.15.0-203.213)
- CVE-2026-68426: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-72399: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-74345: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-89530: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-89652: linux-libc-dev 5.15.0-202.212 (fix: 5.15.0-204.214)
- CVE-2026-89659: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-89708: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-90037: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-90162: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-93221: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-98365: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-98432: linux-libc-dev 5.15.0-202.212 (fix: 5.15.0-203.213)
- CVE-2026-98805: linux-libc-dev 5.15.0-202.212 (fix: 5.15.0-204.214)
- CVE-2026-99287: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99306: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99310: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99343: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99344: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99355: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99362: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99366: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99460: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99540: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99590: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99676: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99852: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99890: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-99896: linux-libc-dev 5.15.0-202.212 (fix: not listed)
- CVE-2026-75595: io.netty:netty-handler 4.1.118.Final (fix: 4.2.17.Final, 4.1.137.Final); io.netty:netty-handler 4.1.118.Final (fix: 4.2.17.Final, 4.1.137.Final)
- CVE-2024-47561: org.apache.avro:avro 1.9.2 (fix: 1.11.4)
- CVE-2022-46337: org.apache.derby:derby 10.16.1.1 (fix: 10.14.2.1, 10.16.1.2, 10.15.2.1)
- CVE-2025-14813: org.bouncycastle:bcprov-jdk18on 1.80 (fix: 1.80.2, 1.81.1, 1.84)
- CVE-2026-8763: org.bouncycastle:bcprov-jdk18on 1.80 (fix: 1.85)
- CVE-2019-10202: org.codehaus.jackson:jackson-mapper-asl 1.9.13 (fix: not listed)

No runtime security gate passed. Therefore no local[2] execution, Delta write/read/history, actual runtime feature parity, idempotency/restart trials or 1k/10k/100k performance measurements were authorized or performed. Existing independent batch contracts/parity fixtures passed; those results do not qualify Spark adapters. No adapter changes were made in R1.

Final resources: project scanner cache 3.4 GiB (below5), temporary directory zero after scans (observed 252 MiB during remote analysis; peak not sampled), non-scanner project files ~707 MiB, project total ~4.1 GiB plus existing external dependency cache ~614 MiB. Reused/protected Docker images and research resources remained unchanged. Workspace free disk remained79 GiB; no additional JVM runtime installation. General and Java DB limits were respected at observed checkpoints; the Make preflight is not a filesystem quota.

Regression evidence: 63 tests passed, 87.98% coverage. All four notebooks executed from fresh kernels in 6.832/1.983/5.449/4.935 seconds (total19.217 seconds), peak sampled process-tree RSS437563392 bytes. M1.5 image security and M2.0 storage runtime blockers remain preserved. Next decision must establish a supported security-qualified Spark/Delta distribution; do not execute either rejected image or continue to Trino deployment.


## M2.2 analytical query qualification (2026-12-23)

Decision: **M2_2_PARTIAL**. Implement Gold as parameterized query contracts in `liquiditygraph/analytics.py`, without a new service, client dependency or deployment configuration. The four contracts (`flows`, `counterparties`, `concentration`, `stress`) consume the existing reconciled Silver columns. Return SQL plus bound timestamp parameters; restrict identifiers to one to three lowercase SQL identifiers and reject unknown query/dialect names. Trino timestamps explicitly normalize to UTC; the independent SQLite fixture uses UTC timestamps. The interval is `(start, prediction_time]`, matching the existing rolling feature boundary. Exact duplicate rows collapse; upstream Silver validation must reject conflicting event IDs before these queries. Only institutions with activity appear; an empty interval produces no rows.

Settled incoming/outgoing and net values remain integer cents, subject to SQL BIGINT aggregate capacity. Rejected attempts contribute counts/rates, never settled cash movements. Counterparty summaries represent synthetic payment activity, not authentic credit exposures. Concentration reports outgoing-payment largest share and HHI; ratios use floating arithmetic, with NULL for zero settled volume. Stress reports observed net outflow and rejection pressure, not the future stress label or a regulatory liquidity measure. No separate feature engine is introduced.

### Candidate and connector boundary

One candidate evaluated within the bounded investigation: official `trinodb/trino:484`, index digest `sha256:0d22d9d4333a49dbb3194118d9a14e6726ed90f7eb76afdfe883df90a8b6ece1`, Linux amd64 manifest `sha256:53ae4217c7cf8447d620ac5d84c3d1f5b1f60677d1fd369ee5b6572fb08bceae`. Manifest architecture inspected without starting the image. [Deployment documentation](https://trino.io/docs/current/installation/deployment.html) for the consulted 484 release requires 64-bit Java 25, minimum 25.0.1; host Java 21 is unsuitable. Exact bundled JVM patch remains unexecuted/unqualified. Do not use a mutable tag for future qualification.

The [Delta connector](https://trino.io/docs/current/connector/delta-lake.html) reads Delta transaction logs natively and requires Hive Metastore or AWS Glue metadata. A future bounded catalog needs `connector.name=delta_lake`, a reachable `hive.metastore.uri` for HMS, and a supported filesystem; S3 uses `fs.s3.enabled=true` with explicit endpoint/credentials/path-style settings where required. Upstream tests AWS S3 and MinIO; this does not qualify our blocked MinIO distribution. No substitute object store or hand-written Delta log was used.

Version-specific Context7 evidence for 484 lists reader/writer support for column mapping, deletion vectors, timestamp-without-timezone and vacuum protocol; reader support for type widening, V2 checkpoints and Iceberg compatibility V1/V2; writer-side handling of append-only, invariants/check constraints and change data feed. This is not universal protocol compatibility. Start future qualification with a genuine minimal reader-version-1 table, inspect actual protocol versions/table features and `$properties`, then test each required feature explicitly. No exhaustive numeric reader/writer compatibility assertion is established here. Spark 3.5.5 and 4.0.5 remain rejected (154 HIGH/5 CRITICAL and 1012 HIGH/61 CRITICAL respectively); no qualified Delta writer/catalog exists locally.

### Security evidence

Trivy 0.77.0 remotely scanned the immutable amd64 image using `.build/trivy` and `TMPDIR=$PWD/.build/scanner-tmp`, Java scanning enabled, no vulnerability suppression. General DB version 2 updated 2026-12-23T19:14:37Z (next update December 24); Java DB version 1 updated 2026-12-22T00:59:44Z (next update December 25). Scan completed without extraction/download errors: **25 HIGH, 0 CRITICAL**, comprising 8 JAR and 17 Go launcher findings. OS identity is `none` with no OS-package results: OS coverage is unestablished, not a clean OS assertion. Candidate is rejected regardless; no runtime was started. A second candidate was not necessary to establish this blocker and was not investigated.

Ignored local evidence: `.build/m22-trino484-scan.json` SHA-256 `78377cfe2a2add025aa0b7400e750a0b565dee89dcb3f57497157b284a18578e`; CycloneDX `.build/m22-trino484-sbom.json` SHA-256 `795ccabead2997524878100875fd148fedbf12fb01e3448747b18f243375a694`. Reproduce using `TMPDIR=$PWD/.build/scanner-tmp trivy image --image-src remote --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --format json --output .build/m22-trino484-scan.json trinodb/trino@sha256:53ae4217c7cf8447d620ac5d84c3d1f5b1f60677d1fd369ee5b6572fb08bceae`; generate CycloneDX with the same immutable input and `--format cyclonedx`. Refresh expired databases before any future gate; successful scanner exit alone does not pass the severity gate.

| HIGH finding | Package | Installed | Reported fix |
| --- | --- | --- | --- |
| CVE-2026-89407 | com.fasterxml.jackson.core:jackson-core | 2.22.2 | 2.18.11, 2.21.7, 2.22.3 |
| CVE-2026-89425 | com.fasterxml.jackson.core:jackson-core | 2.22.2 | 2.21.7, 2.22.3, 2.18.11 |
| CVE-2026-91776 | com.fasterxml.jackson.core:jackson-databind | 2.22.2 | 2.18.11, 2.21.7, 2.22.3 |
| CVE-2026-91777 | com.fasterxml.jackson.core:jackson-databind | 2.22.2 | 2.21.7, 2.18.11, 2.22.3 |
| CVE-2026-102554 | com.google.guava:guava | 33.4.8-jre | 33.7.2-android |
| CVE-2026-102554 | com.google.guava:guava | 33.7.1-jre | 33.7.2-android |
| CVE-2026-102554 | com.google.guava:guava | 33.7.1-jre | 33.7.2-android |
| CVE-2026-2332 | org.eclipse.jetty:jetty-http | 11.0.26 | 12.1.7, 12.0.33, 11.0.29, 10.0.28, 9.4.60 |
| CVE-2026-56851 | golang.org/x/text | v0.40.0 | 0.41.0 |
| CVE-2026-111943 | stdlib | v1.26.5 | 1.26.10, 1.27.3 |
| CVE-2026-33818 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-39821 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-46600 | stdlib | v1.26.5 | 1.26.6, 1.27.0-rc.3 |
| CVE-2026-56853 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-56858 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-56859 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-56860 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-56862 | stdlib | v1.26.5 | 1.25.13, 1.26.6, 1.27.0-rc.3 |
| CVE-2026-78667 | stdlib | v1.26.5 | 1.26.9, 1.27.2 |
| CVE-2026-78669 | stdlib | v1.26.5 | 1.26.9, 1.27.2 |
| CVE-2026-97031 | stdlib | v1.26.5 | 1.26.9, 1.27.2 |
| CVE-2026-97044 | stdlib | v1.26.5 | 1.26.12, 1.27.5 |
| CVE-2026-97048 | stdlib | v1.26.5 | 1.26.12, 1.27.5 |
| CVE-2026-97049 | stdlib | v1.26.5 | 1.26.12, 1.27.5 |
| CVE-2026-97053 | stdlib | v1.26.5 | 1.26.12, 1.27.5 |

### Verification and remaining runtime gate

Independent SQLite execution on hand-calculated fixtures verifies cash-flow conservation, rejected treatment, counterparties, concentration, stress ratios, exact duplicates, empty intervals, boundaries, identifiers and integer amounts above 2^53. Existing Python rolling-reference results agree on incoming/outgoing/net flow. SQLite results do not establish Trino parsing, execution or Delta interoperability.

`make check`: 68 tests pass, 88.16% coverage (81% gate), Ruff lint/format pass. Four fresh-kernel notebooks pass in 6.355/2.093/5.425/4.861 seconds, total 18.739 seconds; sampled process-tree peak 437485568 bytes. No notebook modifications. Future runtime gate: qualify complete image/OS/JVM security first; bounded single Trino instance (2 GB target subject to supported runtime minimum), genuine Delta fixture via a qualified writer, catalog registration, all four queries versus reference, point-in-time/duplicate/invalid-table failures, restart persistence, and measured startup/query latency/process-tree RAM/storage growth. Only then claim Trino SQL and Trino–Delta interoperability separately from MinIO and full Spark pipeline qualification.

Observed resources: scanner cache 3.4 GiB, scanner temporary directory zero after completion, remaining project files 708 MiB (~4.1 GiB total), workspace free 79 GiB; `/tmp` free 1.4 GiB on separate 7.7 GiB tmpfs. No installed dependencies, new Docker images/containers, JVM execution or external resources. Scan/SBOM together ~1.8 MB. No runtime startup/latency/throughput measurement is available. Maintain scanner 5 GiB target, project 40 GB ceiling, 8 GB aggregate containers, <100 MB fixtures, 30 GB preferred reserve and 25 GB stop threshold. M1.5 and M2.0 blockers persist; independent M3 contract work may be proposed, but integrated infrastructure is not ready and no Kafka deployment is authorized here.


## M3.0 Kafka event infrastructure qualification (2026-12-23)

Decision: **M3_0_PASS**, bounded single-broker localhost qualification only. `liquiditygraph/events.py` reuses `finance.Transaction` and generator semantics; no second feature engine or schema registry. The flat schema-v1 JSON adds an explicit `simulation_id` to transaction fields, keeps integer USD cents (positive signed-BIGINT range), requires settled/rejected outcomes and aware event time, normalizes publication timestamps to UTC, sorts keys and rejects unknown/duplicate JSON fields, invalid identifiers/types, oversized payloads and mismatched transport keys. Simulation IDs are caller-owned stable namespaces: reuse one only for the same dataset/simulation; changed payloads under an existing event identity are rejected.

Producer configuration enables idempotence, `acks=all`, five retries, bounded delivery/request deadlines and a 10k-message/32 MiB queue. `publish` applies backpressure via polling, validates each event before enqueue, collects acknowledged partition/offsets, checks delivery failures and pending flushes, and flushes on exit. The batch is not atomic: earlier valid events may already be delivered when a later event fails. Key `simulation_id:sender` groups a sender's events within a simulation. Ordering is per partition for the serialized producer submission sequence with an unchanged partition count/partitioner; changing partitions, multiple producers, replays and different keys do not establish global event-time ordering. Producer idempotence does not deduplicate application resubmission or provide end-to-end exactly once.

The bounded qualification consumer uses groups, earliest fallback, disabled automatic commits/offset storage, and synchronous offset+1 commits after processing and a durable SQLite receipt. Receipt identity is `(simulation_id,event_id)` plus canonical payload SHA-256. Identical replay is skipped and committed; conflicting identity, malformed events, wrong keys, processing failure and transport errors stop without advancing that message. Commit partition errors are checked. Connections close on exit. Receipts persist across restarts/groups; processing callbacks must remain idempotent because a crash after external processing but before receipt commit can repeat effects. This is at-least-once delivery with receipt-based duplicate suppression, not atomic external effects. Poison messages require explicit owner resolution/replay; no silent skipping or dead-letter service. The receipt ledger is for bounded qualification, not a distributed Flink state store.

### Reused engineering evidence and current security gate

CogniFlow was inspected read-only under `/home/pnmynh/Documents/personal-cognitive-load-monitor`; no application code copied or resources changed. Its Kafka recipe starts with official Kafka 4.4.0 index digest `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`, pins Alpine remediation packages, checksum-verifies LZ4 1.11.4 and Snappy 1.1.10.9 replacements, and retains non-root `appuser`. Its subsequent S2.1 layer pins BusyBox 1.37.0-r35 and OpenSSL 3.5.10-r0. Most useful runtime lesson: explicitly set `KAFKA_LOG_DIRS` to the mounted persistent directory; image defaults previously lost intended persistence. Historical scan/image IDs are not current qualification evidence.

Read-only source recipe SHA-256 `b9817fe570d8b71a9651d4e8b6480572f66a399ddaf19273cfc4e6faf62f9f70`; S2.1 patch recipe SHA-256 `d09c5030307970958cbd7f624bcbb426af1f938e3fb58ee1ebcd5994e7d46e3b`. These external recipes document provenance; this repository does not claim a reproducible rebuild was executed.

One candidate evaluated: existing local `cogniflow-kafka:s21-20261222`, exact image ID `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb`, Linux amd64, 731 MB shared pre-existing image. Actual execution reports Kafka **4.4.0** and Temurin **25.0.4.1+1**. This local ID is not a published registry manifest; another host must obtain/verify the artifact or reproduce and rescan a new candidate before running. [Apache release inventory](https://kafka.apache.org/downloads/) identifies the supported release; [KRaft Docker guidance](https://kafka.apache.org/44/getting-started/docker/) informs the combined broker/controller profile. No ZooKeeper.

Trivy **0.77.0** scanned the exact ID afresh with the persistent workspace cache/TMPDIR, Java enabled and no suppressions. **0 HIGH/0 CRITICAL**, complete successful Alpine OS scan (53 packages) and Java scan (111 package records), no unsupported-OS or extraction errors. CycloneDX inventory contains 165 components; this inventory complements the separate vulnerability scan. DB version 2 updated 2026-12-23T19:14:37Z, next update December 24; Java DB version 1 updated 2026-12-22T00:59:44Z, next update December 25. No findings suppressed or unsafe exceptions granted.

Local ignored evidence identities:
- `.build/m30-kafka-scan.json`: SHA-256 `2a84c91f7d9ff62e949c47be403a97e1392b9c1fe2e2db03c239589e5a87f8d7`.
- `.build/m30-kafka-sbom.json`: SHA-256 `253f839d55940614cb40b7f71754127ee241a13ad2cdfd42d44cc1cc9d2a3d82`.
- `.build/m30-client-scan.json`: SHA-256 `349989ee495f04e6d8f9aee19228a4c2e2a6c293117d57693d557cd17e830e36`.

Client locked in `uv.lock`: confluent-kafka **2.16.2**, actual librdkafka **2.16.0**, Python **3.14.10**. Context7 served nearest indexed 2.16.0 client documentation; actual installed APIs were runtime-tested. The independent full application lockfile scan found existing orjson **3.13.0** advisories: CRITICAL CVE-2026-120506 and HIGH CVE-2026-111182/CVE-2026-111186, no listed fixes. No findings attributed to confluent-kafka in that scan; lockfile scanning is not a complete native-client binary audit. This does not qualify the broader application supply chain or resolve M1.5. Do not rebuild/execute rejected inference, Spark or Trino images.

### Reproduction and actual lifecycle

Refresh the evidence before future execution:

```sh
TMPDIR="$PWD/.build/scanner-tmp" trivy image --image-src docker --cache-dir .build/trivy --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --format json --output .build/m30-kafka-scan.json sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb
TMPDIR="$PWD/.build/scanner-tmp" trivy image --image-src docker --cache-dir .build/trivy --format cyclonedx --output .build/m30-kafka-sbom.json sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb
LG_KAFKA_RUNTIME=1 uv run --locked pytest tests/test_kafka_runtime.py -s
```

Docker access is required. The opt-in test fails closed on wrong image/architecture, stale DB/scan, missing Java/OS coverage, HIGH/CRITICAL findings or low disk. It creates only uniquely named project-labelled container/volume resources, binds the broker to localhost, and removes its own resources in `finally`. No changes to protected resources. Default `make check` skips this broker test; final qualification explicitly used `LG_KAFKA_RUNTIME=1 make check`, so it was executed in the full suite.

Actual KRaft broker/controller: one CPU, 2 GiB memory cap, 256–512 MiB JVM heap, three data-topic partitions, replication one, auto topic creation disabled; explicit persistent log path and 1 MiB log segments. Only the financial topic and deliberately malformed-event test topic were created. Per-key partition stability, sender submission ordering and increasing partition offsets were asserted. Every consumed transaction matched the generated reference. Original consumer-group offsets matched high watermarks (zero lag), then a fresh consumer saw only appended data. After graceful broker stop/start, a fresh group replayed **11,002 records: 11,000 processed identities and 2 suppressed duplicates**; the original group's offsets and receipts also survived. Invalid producer input was rejected before enqueue, an explicitly injected malformed message was rejected twice across consumer restarts without commit, and a stopped-broker delivery timed out before the same producer recovered after broker restart. External transport fakes additionally verify queue pressure, conflicting identity, wrong keys, processor failure and commit errors; they are separate from actual broker evidence.

Initial harness failure was `_DESTROY` during asynchronous topic creation: the temporary AdminClient was collected before its Future completed. Retaining the AdminClient fixed the root cause; the final full lifecycle was repeated after that fix and stronger ordering assertions.

| Events | Producer elapsed (s) | Producer events/s | Consumer elapsed (s) | Consumer events/s | Publication-to-processing p50/p95 (s) | Lag |
| ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 1000 | 1.038 | 963.8 | 4.413 | 226.6 | 5.029/5.395 | 0 |
| 10000 | 0.540 | 18516.0 | 4.422 | 2261.5 | 2.951/4.477 | 0 |

Final run under coverage instrumentation: startup **6.016 s**, restart/readiness **6.306 s**, sampled peak Docker memory **455.6 MiB** (not a continuous high-water measurement), allocated broker data **7,800 KiB** before deleting the qualification volume. Latencies measure publication submission to processing in a deliberately staged publish-then-consume workload, including group startup and batch waiting; they are not network-only or steady-state streaming latency. Zero unexpected lifecycle failures, one expected stopped-broker delivery failure, one invalid publication and two controlled malformed-consumption rejections. Readiness transport retries during startup are expected. 100k was optional and not run; no multi-broker fault-tolerance, production capacity or sustained benchmark claim.

Final verification: **74 tests passed, 89.18% coverage**, including real broker integration; Ruff lint/format and all four fresh-kernel notebooks passed. `git diff --check` passed. No notebooks modified. Scanner cache **3.4 GiB**, scanner temporary directory zero after completion, other project files **724 MiB** (~4.1 GiB total), workspace free **79 GiB**. Additional client environment growth ~15 MiB; no image build/pull. Protected CogniFlow workload remained running (~2.8 GiB observed); Kafka stayed within its independent 2 GiB limit. Test container and volume removed, no broker left running. Preserve 5 GiB scanner target, 40 GB project ceiling, 8 GB container ceiling, <100 MB datasets and 25 GB free-disk stop gate.

M1_5_PARTIAL, M2_0_PARTIAL, M2_1_PARTIAL and M2_2_PARTIAL remain unchanged. M3.1 can begin stateful Flink implementation only when separately authorized, using these event/offset contracts; its own runtime security and checkpoint/window/replay gates remain mandatory. Integrated Spark/Delta/Trino/MinIO readiness and production transport authentication/TLS are not established by this localhost-only qualification.
