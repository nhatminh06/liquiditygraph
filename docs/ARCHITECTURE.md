# Architecture (target, unqualified)

```mermaid
flowchart LR
  P[Public observations] --> B[Spark batch]
  S[Synthetic transactions] --> K[Kafka]
  B --> D[Delta Lake on MinIO or GCS]
  K --> F[Flink event-time windows]
  F --> D
  F --> KF[Kafka feature topic]
  KF --> FM[Bounded feature materializer]
  FM --> R[Redis online features]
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

An external CogniFlow project was inspected read-only; no application code was copied and no resources were changed. Its Kafka recipe starts with official Kafka 4.4.0 index digest `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`, pins Alpine remediation packages, checksum-verifies LZ4 1.11.4 and Snappy 1.1.10.9 replacements, and retains non-root `appuser`. Its subsequent S2.1 layer pins BusyBox 1.37.0-r35 and OpenSSL 3.5.10-r0. Most useful runtime lesson: explicitly set `KAFKA_LOG_DIRS` to the mounted persistent directory; image defaults previously lost intended persistence. Historical scan/image IDs are not current qualification evidence.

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


## M3.1 stateful financial stream qualification (2026-12-23)

Decision: **M3_1_PASS**, isolated local Kafka–Flink–Kafka only. Java DataStream was selected because strict duplicate/conflict checks, cumulative balances and final event-time rolling snapshots fit a keyed process function directly; SQL tumbling windows would change the existing financial semantics. Python 3.14 is only the qualification/reference client, not a PyFlink runtime. `streaming/FinancialJob.java` contains the processor; `streaming/build.py` pins artifacts/build inputs; `liquiditygraph/streaming.py` validates output without implementing another Python feature engine.

### orjson remediation

The exact pre-remediation findings were CRITICAL CVE-2026-120506 and HIGH CVE-2026-111182/CVE-2026-111186 in orjson3.13.0. Paths: DVC3.67.1 → dvc-data3.18.3 → orjson, and dvc-data → sqltrie0.12.0 → orjson. Official PyPI metadata had no newer fixed upstream release. Removing orjson alone is unsafe functionally: the shipped sqltrie fallback calls `json.load` with a decoded string. A downgrade or local monkeypatch was not used.

[Trail of Bits' primary guidance](https://blog.trailofbits.com/2026/12/10/unpatched-critical-vulnerabilities-in-orjson/) supplies a maintained transitive migration: `meteorjson[orjson]==3.13.0` with its locked meteorjson-orjson0.1.0 import hook, and `[tool.uv] exclude-dependencies=["orjson"]`. DVC remains installed and required; the original orjson distribution is absent from both lock and active environment. Fresh-process tests assert imported `orjson.loads/dumps` are the meteorjson implementations and both dvc-data/sqltrie serialization paths preserve nested values and cents above2^53. Full lockfile rescan including development dependencies: **0 HIGH/0 CRITICAL**. Actual isolated DVC restoration matched SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`; all four notebooks passed after migration. The initial quarantine/no-DVC notebook failure was superseded by this supported migration, not bypassed. Replace the temporary hook/fork before its May31,2027 maintenance deadline; future dependency changes must repeat import/serialization and absence checks.

### Two candidates and supply-chain evidence

CogniFlow recipes/evidence were inspected read-only: Flink1.20.5, Java17, separate Kafka connector, persistent checkpoint directory, stable operator identities and checkpointed source offsets. Protected files, images and research resources were unchanged. Prior scans were not reused as current attestations.

Candidate1: existing `cogniflow-flink:s21-20261222`, image `sha256:bc8d0cd393751084d439a74c7c271e38fbde13114e6c5dc1b9b8009c1f0595c7`. Fresh image scan reported zero HIGH/CRITICAL across Ubuntu and indexed Java packages, but the inherited shaded application hid Kafka client metadata. Its `kafka-version.properties` and source POM establish client3.4.0; supplementary scan of the upstream client JAR found **HIGH CVE-2026-35554**, fixed in3.9.2/4.0.2/4.1.2. Candidate rejected without execution. A metadata-only zero was not accepted as complete qualification.

Candidate2: local `liquiditygraph-flink:m3.1`, exact final image **`sha256:793c51d71d4336c4e0ce2dc92e72692c4a36c966e548188da72187373d4334f5`**, Linux amd64; Flink **1.20.5**, Scala **2.12**, actual Temurin **17.0.21.1+2**. Connector **3.4.0-1.20**, connector-base **1.20.5**, Kafka client **3.9.2**, LZ4 **1.11.4**, Snappy **1.1.10.9**. Client3.9.2 is an explicit override of the connector's older default; actual interoperability with Kafka4.4.0 was qualified. [Connector artifact](https://central.sonatype.com/artifact/org.apache.flink/flink-connector-kafka/3.4.0-1.20) and [Flink Kafka documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) establish the intended runtime line; tests establish this exact combination, not all combinations.

The COPY-only build verifies the local parent ID, replaces its inherited application JAR completely with LiquidityGraph classes (the historical on-image filename remains), and installs individually identifiable dependencies. No shell/application was executed in the rejected parent; no CogniFlow application classes were copied into LiquidityGraph source. Maven downloads have SHA-256 pins in the build script. Host javac21 compiles with `--release17 -proc:none`. Rebuilds require a new image identity and scan; bit-identical JAR/image rebuilds are not claimed.

Final Trivy **0.77.0** image scan: **0 HIGH/0 CRITICAL**, 147 Ubuntu22.04 package records and55 Java records, explicitly including connector3.4.0-1.20 and Kafka client3.9.2. Java scanning enabled, no unsupported-OS/extraction errors or suppressions. CycloneDX inventory:203 components. General DB version2 updated2026-12-23T19:14:37Z/nextDecember24; Java DB version1 updated2026-12-22T00:59:44Z/nextDecember25. Kafka used its freshly scanned M3.0 exact image `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` with no HIGH/CRITICAL findings.

| Local ignored evidence | SHA-256 |
| --- | --- |
| `.build/m31-final-scan.json` | `d6b4477b7b7c2761802df478f462368d0722f3bc709c93c1279177fe83fd3b70` |
| `.build/m31-final-sbom.json` | `92038f47e45c5cc4ed5f05ebb8ad785aebb668eb7581b1a173f13397e9bb3d71` |
| `.build/m31-remediated-lock-scan.json` | `17cdb7aea16438126f12e3dd0c82370134c1a157791eea67a081c8060c0db06f` |
| `.build/m31-embedded-client-scan.json` | `19af5730b9721aba5fa1f79a56d45a359fee5bb66bbc0f36b0fef88be5fcaac8` |
| `.build/stream-image/financial.jar` | `14fb0af03de01e82fda6bf1caab3b579d930b1027caa58c4fd5bff50eccd8079` |

### Feature and state contracts

Qualification profile: five configured synthetic institutions, initial liquidity1000 cents each, at most eight explicitly named simulations; unknown institutions are rejected. This profile is not a generic manifest-driven financial deployment. Kafka source parallelism and processing parallelism are1, with one input partition for the qualified bounded-arrival policy. State is keyed by simulation, so all institutions and equal-time events reconcile together in `(timestamp,event_id)` order. Sender/receiver and integer amounts retain the existing event schema. Settlement status must agree with funded balances; overflow is detected rather than wrapped.

Watermarks: maximum observed event timestamp minus2 seconds (Flink's millisecond watermark boundary), emitted every200ms after validation. Output points are minute-spaced, starting at the first accepted event's ceiling minute. Each final snapshot includes all equal-time events and uses **(t-window,t]** for60/300/900/3600 seconds; nanosecond timestamp comparisons prevent sub-millisecond future leakage. This is a rolling snapshot cadence, not tumbling aggregation. Final emission waits for the watermark to pass the point. Explicit event-time advancement fixtures qualify the hour window without a real-hour wait; wall-clock silence alone does not advance event time.

For each institution the output includes available liquidity/utilization, incoming/outgoing cents, net cash flow, net outflow, transaction count, rejected ratio and settled signed-flow population volatility for all four windows. Integer arithmetic is exact within signed64-bit aggregate range; ratios/volatility use doubles. Rejected payments affect attempt counts/rates but not settled cash or volatility. Output carries schema1, synthetic provenance, simulation/institution identity, prediction time, explicit window convention and deterministic `simulation:institution:epoch_milliseconds` feature ID, also used as the Kafka key.

MapState retains pending/trailing events for the hour-long history; event-time timers expire history and dedup entries after their final useful snapshot. Cumulative balances remain five values per configured simulation. A hard100k retained-event cap per simulation fails the job rather than growing indefinitely if watermarks stall. Exact duplicate payloads are dropped within retained history; conflicting IDs in that history are rejected/countable. New records at/before finalized time/watermark are dropped and counted late, without revising published snapshots. Dedup/conflict memory is bounded, not a lifetime global ledger: expired IDs with altered future timestamps are outside this guarantee. Upstream identities must remain stable. Minute emission stops after history empties and resumes on new accepted activity; constant-size balance state survives.

Checkpoint interval2s, HashMap state backend, persistent project-owned `file:///state/checkpoints`, retained externalized checkpoints and stable source/process/sink UIDs. KafkaSource restores offsets from Flink state; KafkaSink is explicitly **AT_LEAST_ONCE**. Internal checkpoint consistency does not establish end-to-end exactly once. Recovery may republish identical deterministic feature IDs; downstream consumers must upsert/deduplicate. Zero output duplicates were observed in this controlled test, not guaranteed. Redis remains deferred.

### Actual acceptance and measurements

Hand fixtures verify all four windows, exact lower/upper boundaries, equal timestamps, sub-millisecond future exclusion, bounded out-of-order arrivals, duplicates, conflicts, rejected treatment, cash conservation and late dropping against both `features.features` and the independent Decimal-based batch oracle. Stateful parity passed again after interruption/restoration, including hour-boundary/empty-window points. Workload parity also passed at the first, minute1 and final snapshot for1k/10k generated transactions; not every workload snapshot is independently recomputed.

The job was cancelled after completed checkpoints, then restarted with the actual retained `_metadata` checkpoint. REST aggregates can lag checkpoint finalization; selecting an earlier reported checkpoint raced retention, so the final harness identifies the retained on-disk checkpoint and verifies its completed details. Java17 module access is supplied through `JAVA_TOOL_OPTIONS` while preserving Flink defaults; overriding unquoted Flink JVM settings had concatenated options and failed startup. Both defects were resolved before the final full run.

Final original/restored job IDs: `f31c59b51963408fb4c7c0b6a60fca70` → `390bb05716106d1271c01b7f6459db8c`. Restored completed checkpoint4: 11484 bytes/52ms; final checkpoint27: 1113999 bytes/30ms. Recovery to verified feature output **3.096s**. Kafka committed/high offsets **11015/11015**, lag0. Counters:1 late,1 duplicate,1 conflict before restart;7432 history entries cleaned after restart; rejected input outcomes716/7427 for1k/10k.

| Input events | Publish seconds | Input events/s | Verified output records through final point | End-to-end seconds | Observed output records/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 | 0.033 | 30101.6 | 90 | 2.801 | 32.13 |
| 10000 | 0.358 | 27906.3 | 840 | 39.479 | 21.28 |

Measurements are from the final coverage-enabled local run. Operator timer processing (state reads, financial computation, serialization and downstream collect) averaged **113.527ms per point** for five institution records, maximum **384.650ms**. This is distinct from the event-time watermark/cadence delay of up to a minute plus the2s out-of-order allowance. End-to-end workload times include publication, processing, sink and qualification consumer observation after explicit watermark-advancement events; they are not network-only latency. Kafka/Flink readiness took **9.353/10.905s**. No production-capacity extrapolation.

Sampled container peaks: Kafka295.5 MiB, JobManager350.7 MiB, TaskManager659.7 MiB; sampled simultaneous aggregate1218.7 MiB. Sampled aggregate CPU peak219.89% across three one-CPU containers. These are sampled Docker stats, not continuous high-water marks. Caps: Kafka1 GiB, JobManager1 GiB, TaskManager2 GiB (Flink3 GiB aggregate, below4 GiB target). Protected CogniFlow remained running; project limits stayed below8 GB. Final checkpoint storage1108 KiB; broker allocated5456 KiB before removal. Project directory4.4 GiB including scanner3.4 GiB; external uv cache629 MiB; final image1,529,832,039 bytes reuses its parent, adding13.2 MB dependencies and16.4 kB job layer. Conservative attribution including the reused image/cache remains below7 GiB/40 GB. Workspace free79 GiB; scanner temporary directory zero. No global pruning or unrelated modifications.100k trial optional/not run; local fixtures stayed below100 MB.

Final `LG_FLINK_RUNTIME=1 LG_KAFKA_RUNTIME=1 make check`: **79 passed,89.06% Python coverage**, Ruff lint/format pass, one existing FastAPI/Starlette deprecation warning. Both real infrastructure suites executed sequentially; no skipped runtime gates in that run. All four notebooks passed from fresh kernels after remediation, isolated DVC restoration matched its digest, and whitespace checks passed. Java code is covered by direct reference and real runtime tests; the percentage is Python coverage, not Java line coverage. Test containers, volumes and networks removed; local checkpoint evidence remains under ignored `.build/`.

Reproduction: `python3 streaming/build.py`, then scan the new exact image with Trivy using the workspace cache/TMPDIR and HIGH/CRITICAL exit gate, and generate its CycloneDX inventory. The opt-in tests read `.build/m31-final-scan.json`, validate image architecture/identity, scan/DB freshness and OS/Java coverage before starting services. Refresh M3.0 Kafka evidence at `.build/m30-kafka-scan.json` if stale; run `LG_FLINK_RUNTIME=1 LG_KAFKA_RUNTIME=1 make check`, then `make notebooks` and `git diff --check`. Docker access, host javac/jar and network access to checksum-pinned Maven artifacts are prerequisites. No image publication or hosted CI result is claimed.

M1_5_PARTIAL and all M2 blockers remain preserved; this resolves only their newly identified Python orjson dependency issue, not rejected inference/Spark/Trino images or MinIO qualification. M3.2 Redis implementation can proceed only when authorized, with its own security and offline/online parity gates. No Redis, cloud, full-stack or multi-node qualification performed.


## M3.2 online feature store qualification (2026-12-23)

Decision: **M3_2_PASS**, local synthetic Kafka → Flink → Kafka → Redis → FastAPI qualification. Reuse the existing feature computation, `ml.SCHEMA` ordering, API preprocessing/inference, verified MLflow bundle and unchanged Flink JAR/image. `online.py` supplies storage/consumer/CLI; no additional financial engine, schema service or infrastructure abstraction. The existing runtime test is extended behind `LG_ONLINE_RUNTIME=1`; default qualification scopes remain unchanged.

### Runtime and security

One Redis candidate evaluated: existing CogniFlow `cogniflow-redis:s21-20261222`, exact image **`sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097`**, Linux amd64, actual Redis **7.4.12**. Read-only recipes show official Redis7.4.12/Alpine3.22 parent `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`, then pinned BusyBox/OpenSSL remediation. No CogniFlow files, images or running resources modified. redis-py **8.2.1** is locked and actually interoperated; Context7 served current docs because8.2.1 was not indexed. Explicit8-connection pools,0.5s connect/read timeouts, protocol2 and zero implicit retries avoid the client's longer default retry policy. Consumer retries are bounded separately at3 attempts.

Trivy0.77.0 completed a fresh scan: **0 HIGH/0 CRITICAL**,20 Alpine3.22.8 OS packages. The source-built Redis executable is not identified as an OS package: upstream [7.4.12 release notes](https://github.com/redis/redis/blob/7.4.12/00-RELEASENOTES) and [security advisories](https://github.com/redis/redis/security) were reviewed separately, resolving older `TBD` advisory metadata against branch fixes (including7.4.6 Lua fixes and7.4.9/7.4.10/7.4.11/7.4.12 fixes). This is not a binary-code audit or a claim that the OS scanner indexes Redis itself. The authenticated-protocol abuse note without a CVE remains an operational resource risk; public exposure is not qualified. No vulnerability suppression or security exception used. The [upstream license record](https://redis.io/legal/licenses/) identifies7.4.x as dual **RSALv2/SSPLv1**, not the Redis8 AGPL option.

Binary SHA-256 from the exact image: `9e60db11fd4e0ef7f6a36e9b3f12b50bb3883ecbae5de6e98f8470b3c6a1b5c5`. Raw CycloneDX OS inventory is preserved; a separate enriched inventory explicitly marks the manually added Redis application/version/license/binary hash. Full dependency-lock scan including dev dependencies: **0 HIGH/0 CRITICAL**. General DB version2 updated2026-12-23T19:14:37Z/nextDecember24; Java DB version1 updated2026-12-22T00:59:44Z/nextDecember25. Existing Kafka and Flink evidence/architecture/actual image IDs were checked fresh before use: Kafka `aca2f35d81fc…`, Flink `793c51d71d43…`; neither image was rebuilt or substituted.

| Local ignored evidence | SHA-256 |
| --- | --- |
| `.build/m32-redis-scan.json` | `f63e3bbe475bc6d73e3ab28ef600a65ffc25190f18ab3e0bd1849ef3f85c841a` |
| `.build/m32-redis-sbom.json` | `90ac16ee29697e0ebdc0824492f0a6e467684f9130e1a4a17729bdce98739ef8` |
| `.build/m32-redis-complete-sbom.json` | `c12fc93fdcd3b205e818a6813cfcaa598c7f1f5314bc2a9ffa573d0790318eb7` |
| `.build/m32-lock-scan.json` | `7410f76754485701e3763dd52dc1bea17cd031224c1e8e157198c7f56aaf7343` |

### Storage and consistency contract

Keys are scoped by validated simulation/institution identities. Each latest hash contains the complete canonical stream snapshot, immutable ordered model names/vector, payload SHA-256, event-point milliseconds, Redis-server materialization time and storage-expiration time. All30 model inputs preserve their existing names, order and JSON integer/float representation. Unknown/label fields, incomplete windows, malformed identities or mismatched model schema are rejected. Lua treats financial JSON as opaque bytes, avoiding cjson double rounding; actual Redis round trips preserve cents above2^53. The verified model's existing numeric conversion is unchanged.

A short Lua script uses server `TIME`, validates event age/future skew, checks retained per-feature receipts and compares event-point timestamps, then replaces all snapshot fields in a single HSET and applies key/receipt TTLs. No reader can observe a partial model vector: retrieval is one HGETALL followed by schema/hash/vector consistency checks. Newer snapshots replace older ones; older unseen snapshots are rejected; identical retained receipts are duplicates; differing payloads under an identical identity are conflicts. Schema1 binds identity to simulation/institution/time, so same-time ties are exactly duplicate-or-conflict, not arbitrary last-writer wins. Duplicate/older/conflicting updates do not refresh TTL or materialization time.

Defaults: event freshness300s, storage retention600s, allowed future clock skew1s. Policies require finite positive age/retention, retention>=freshness, maximum retention24h and future allowance<=60s. Freshness is measured from event/feature time, never materialization time. Expired data is missing; complete-but-old data is stale. After receipt/key expiration, an old replay is already beyond the acceptance-age bound and cannot resurrect expired features. Missing/incomplete/stale values never become zeros or a cached fallback. The single-instance configuration uses256 MB `maxmemory`, `noeviction`,64 clients and a512 MiB container cap; write refusal propagates as backpressure without Kafka acknowledgment.

The bounded materializer explicitly configures topic/group, validates Kafka keys/schema, processes one record at a time, performs at most3 Redis attempts, commits Kafka offset+1 synchronously only after an accepted/idempotent outcome or a counted/logged deterministic rejection, and closes on stop/deadline. Invalid/schema/simulation/key, stale/future, old and conflict rejections are explicit result counters with sanitized reason-only logs; their handled offsets are committed. Redis/transport/commit failures stop without advancing the current record. This is **at-least-once transport with idempotent materialization**, not distributed exactly once. Receipt memory is TTL bounded; Redis Cluster/multi-instance semantics are not qualified.

### Authentication, persistence and local API

Redis runs as the host's non-root UID on a project-only network, with dropped capabilities, no-new-privileges, read-only image filesystem, localhost-only publication and project-owned bind-mounted AOF storage. Credentials are generated per run, stored only in mode0600 files and removed at shutdown; client config loading rejects group/world-readable files. Distinct materializer/read-only inference ACLs are enforced; administrator credentials are never used by the API. Anonymous and wrong-password authentication were rejected; the inference credential cannot SET. API/service logs exclude credentials, Redis keys and financial payloads.

Persistence uses AOF with `appendfsync always`, no periodic snapshot schedule and bounded rewrite settings. The first default-off ACL configuration caused Lua-propagated AOF MULTI/EXEC replay to fail ACL checks and lose reconstructed keys. It was replaced with a strongly password-authenticated default administrator for internal replay while maintaining restricted application users. Anonymous authentication still fails after restart. Focused and integrated restart tests repeat this exact ACL/AOF/Lua combination. Fsync acknowledgments reduce the usual every-second AOF loss window; storage/hardware failure, restore mistakes and HA are not covered. Replaying Kafka remains the recovery path if persistent state is lost.

`POST /v1/predict/institution` accepts only schema_version and institution_id. The process is bound to a configured simulation; it retrieves/validates the latest full vector, calls the same verified backend as `/v1/predict`, and returns model/version, feature identity/time, materialization time, age and storage expiration. Direct single/batch endpoints remain unchanged. All prediction routes share existing body/admission limits. Missing→404, stale/future→409, invalid/incomplete→422, Redis unavailable→503; no internal exception text is returned. Startup readiness still refers to the verified model, while online-store availability is checked per institution request. `LG_ONLINE_CONFIG` enables this local path; no rejected inference container was executed.

### Actual integrated acceptance

The unchanged qualified Flink artifact processed dedicated online transaction/feature topics on the same isolated qualified broker/JobManager/TaskManager profile.1k/10k deterministic transactions used recent real UTC event times at1ms simulated spacing, explicit event-time advancement and default real-clock freshness checks. No fake inference clock. Final windows matched both the Python reference and independent Decimal oracle for all five institutions; all30 feature positions were checked before ten actual institution/direct HTTP prediction comparisons (probability tolerance1e-14, model/feature identities consistent).

The approved local bundle was loaded/verified in actual Uvicorn subprocesses: logistic model version1, run `5a2c60a988fb45c5b93ab065784a9805`, model SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`, dataset SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`. This establishes synthetic numerical parity, not financial predictive validity.

Forty real concurrent updates raced older/newer snapshots with different financial vectors; concurrent readers observed only complete valid vectors. Explicit older/conflict/duplicate cases and actual expiry passed. Redis restart recovered the exact stored vector/identity/materialization metadata from AOF. To prove the crash window, the controlled test emptied only its owned target/receipts, confirmed a **fresh `applied` Redis write**, injected a Kafka commit failure, verified the group offset had not moved, then replayed the record as one duplicate without corruption. During an actual Redis outage, materialization failed with offsets unchanged and the running HTTP service returned503; restart/replay restored materialization and HTTP200. Consumer restart replay suppressed two additional duplicates and explicitly counted/committed one malformed record. Final materialization lag0. No mocked transport is used for these claims.

| Transactions | Publication to final Redis snapshot (s) | Feature age at observation (s) |
| ---: | ---: | ---: |
| 1000 | 0.919 | 195.6 |
| 10000 | 3.556 | 80.5 |

Performance from the final focused integrated run:1000 sequential SDK GET/validate operations, retrieval P50/P95/P99 **0.230/0.279/0.344ms**, service-time read rate **4253.2/s**. Thirty applied writes: P50/P95/P99 **1.288/1.911/1.954ms**, **685.8/s of summed Redis call time**, excluding Kafka/window waiting, not sustained fresh-write capacity.1000 nonmutating duplicate-update calls: **3959.6/s**. Ten institution HTTP requests: median **2.211ms**, range **1.766–11.954ms**, including cold connection/model effects; direct feature-vector-to-prediction HTTP median **1.520ms**. These tiny unbatched localhost samples are not load/production benchmarks. Flink's minute emission cadence/2s event-time watermark allowance remain distinct from Redis call latency; explicit advancement accelerates qualification. Redis restart **0.356s**, outage recovery through replay **0.198s**. Main30 updates were applied; separately observed duplicate, older, conflict, stale, future and invalid paths are recorded in the runtime tests.

Redis INFO memory **724080 bytes**, sampled Redis container **10.340MiB**. Sampled pipeline-container aggregate **1792.809MiB**, API RSS at readiness/shutdown **171.422MiB**, local materializer/qualification-runner RSS **215.273MiB**. Sum of observed component maxima **2179.504MiB** is conservative, not a synchronized continuous high-water mark. Container caps total4.5 GiB (Kafka1/Flink3/Redis0.5), below the8 GB project ceiling; protected CogniFlow remained unchanged. AOF growth **96KiB**. Project directory4.4 GiB, scanner cache3.4 GiB, external uv cache633 MiB; reused image attribution remains below40 GB. Workspace80 GiB free, scanner temporary directory zero; `/tmp` is separate with1.4 GiB free. No heavy images installed/built, cloud resources or global cleanup.100k optional/not run; local data stayed below100 MB.

Verification: full opt-in matrix **85 passed,88.23% Python coverage**, Ruff lint/format and all four fresh-kernel notebooks pass. Strengthened distinct-vector concurrency and fresh-write/pre-commit crash checks were then repeated against real services, including added API/runner memory sampling; final default regression and standalone Redis results accompany the execution report. `git diff --check` passes. One existing FastAPI/Starlette deprecation warning remains; hosted CI not run. All own containers, volumes, networks and API processes were removed after preserving sanitized evidence; persistent local checkpoint/AOF evidence remains ignored. A read-only extraction's anonymous volume was identified by its own container/volume events and removed specifically, never by pruning.

Reproduce with fresh exact-image scans/SBOM and dependency-lock scan using `.build/trivy` and `TMPDIR=$PWD/.build/scanner-tmp`; preserve manual Redis application identity review because Trivy inventories OS packages only. Run `LG_ONLINE_RUNTIME=1 LG_FLINK_RUNTIME=1 LG_KAFKA_RUNTIME=1 LG_REDIS_RUNTIME=1 make check`, then `make notebooks`. The online probe requires the approved verified `.build/model` bundle; the local CLI/API config format is in README. No image publication, push or merge.

M3_0_PASS/M3_1_PASS remain within their prior scope. M1.5 and all M2 blockers remain; the meteorjson migration replacement deadline remains **May31,2027**. M3.3 may proceed only when authorized with its own Airflow/dependency gates; complete batch orchestration remains constrained by M2 blockers. No Airflow, cloud, HA or full-stack qualification performed.

## M3.3 — bounded local Airflow orchestration

Three manual DAGs in `orchestration/dags/liquiditygraph.py` call the existing Python3.14 application in subprocesses. Airflow runs separately under Python3.13; no financial/ML algorithm was copied into a DAG. `schedule=None`, `catchup=False`, one active run/task per DAG, global LocalExecutor parallelism1, one retry after3s, task timeout180s and DAG timeout15min bound execution. Historical-date replay requires an explicit manual trigger; there is no automatic backfill. Datasets/artifacts remain on disk, never in XCom. A configuration/source digest selects the artifact directory; advisory file locks serialize writes. Dataset generation commits its identity marker last so an interrupted write can replay. Committed checksums are rechecked on reuse. Streaming identities additionally include the explicit Airflow run ID.

| DAG | Task dependency chain | Lineage and limits |
| --- | --- | --- |
| `liquiditygraph_dataset` | generate → validate → features → qualify | Three independently seeded synthetic runs; default1,000 payments each; existing manifest validator plus independent integer-cent reconciliation; existing causal features/900s synthetic labels; run-disjoint train/validation/test partitions. This is the local Python reference, not distributed Bronze/Silver qualification. |
| `liquiditygraph_model` | restore → validate → train → register | Real local DVC restore; expected SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88` and pointer identity checked before fitting; existing four baselines, validation metrics and two MLflow candidate versions. Model hash, experiment/run/version identities and consumed dataset are in `evaluation.json`. No promotion/alias mutation. |
| `liquiditygraph_stream` | readiness → publish → verify → report | Explicit private `.build/airflow-stream.json` localhost profile;1,000 events plus watermark marker, real finite materialization, lag check, Python/independent-oracle features and independently loaded verified model-bundle inference parity. Kafka/Flink remain continuous processors outside Airflow. No services are provisioned by DAG tasks. |

MinIO/Spark/Trino runtime tasks are deliberately absent and remain disabled by their existing security/distribution blockers. The dataset DAG is independent of the fixed DVC training dataset; their identities must not be conflated. Models and synthetic labels remain development evidence, not real financial qualification.

### Runtime selection and security boundary

Two Airflow candidates were evaluated. Read-only CogniFlow inspection supplied the patched Alpine recipe, constraint discipline, existing provider knowledge and persistent metadata approach; its previous direct/mock task evidence was not accepted as scheduler qualification.

| Candidate/component | Exact identity | Fresh evidence and decision |
| --- | --- | --- |
| Existing CogniFlow image | `cogniflow-airflow:s21-20261222`, amd64, image ID `sha256:eb67e9a9658614c409415e4e5aec42c9af586357870a1aac7ca80faa81cda624`; Airflow3.4.0/Python3.11.18 | Trivy0.77.0:38 Alpine packages and133 Python distributions,0 HIGH/CRITICAL; full SBOM generated. Inspected/scanned only. Native application subprocess compatibility favors the isolated native candidate. No CogniFlow resource changed. |
| Selected native runtime | Airflow/core3.4.0, task-sdk1.4.0; Linux x86_64 CPython3.13.18, Astral snapshot20261211 | Locked separately in `orchestration/uv.lock`;135 installed distributions exactly match the non-project lock entries; both lock and installed-root scans0 HIGH/CRITICAL. Application stays Python3.14.10. Native installation has no OCI image digest. |
| Required providers | standard1.21.0, common-compat1.24.0, common-io1.11.3, common-sql3.2.1, smtp3.2.3; dnspython2.9.2 | Standard supplies BashOperator; other providers are core's resolved requirements. No optional Celery/Kubernetes/cloud/provider stack installed. |
| Persistent development metadata | SQLite3.55.0, actual WAL mode, project-owned `.build/m33-*/airflow.db` | LocalExecutor/SQLite demonstrated at parallelism1. No PostgreSQL/broker; SQLite is a development-only qualification, not production/HA capacity. |
| Native library inventory | OpenSSL3.5.10; Expat2.11.0; CPython3.13.18 | Current pinned standalone archive, SHA-256 `611aa9224aa2888f72cb561e68938a16fd6fdfef92a2bbdaee439adf54b61dca`; source/native files checked against it before integration runs. Native C-library/host OS CVE coverage is not established by the Python package scanner; no host OS or production security attestation is claimed. |

The inherited Python3.13.16 probe was superseded before final qualification. The downloaded3.13.18 distribution bundled pip metadata containing setuptools70.3.0/CVE-2025-47273 (HIGH, fixed78.1.1). Qualification stopped on discovery. The **entire unused pip installer and ensurepip bootstrap** were removed from this project-owned distribution, not merely their metadata. Rescan found no remaining installed Python packages in that sanitized base; this is removal evidence, not a claim that Trivy scans CPython's standard library. The Airflow environment itself has135 scanned distributions. No advisory suppression, disabled Java scanning or incomplete initial scan was accepted as final package qualification.

`tests/test_airflow_runtime.py` gates execution on fresh clean lock/installed/sanitized-base reports, both database expiry times, SBOM presence, exact lock/installed package identities, the pinned archive digest, removed installer paths and remaining source/native file identity. Bytecode caches are regenerated in each private Airflow home. API binds127.0.0.1; SimpleAuthManager uses a project-specific user/password and JWT secret, with0600 password input and0700 home. Task environments are allowlisted, conf is JSON in an environment variable rather than shell interpolation, and credentials are never XCom/config parameters. Qualification cleanup stops owned processes and removes credential inputs, retaining metadata/history.

Official references: [Airflow3.4.0 configuration](https://airflow.apache.org/docs/apache-airflow/3.4.0/configurations-ref.html), [database setup/development SQLite boundary](https://airflow.apache.org/docs/apache-airflow/stable/howto/set-up-database.html), [LocalExecutor lifecycle](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/local.html), [Python3.13.18 release/security maintenance](https://www.python.org/downloads/release/python-31318/), [pinned Astral distribution](https://github.com/astral-sh/python-build-standalone/releases/tag/20261211). Context7's Airflow/MLflow responses were cross-checked against installed3.4.0 SDK/provider/CLI source where current documentation differed.

### Reproduce the isolated profile

Qualification is Linux amd64 only. DAG paths derive from the repository location (`LG_PROJECT_ROOT` may override it); no developer home path is committed. Other platforms/interpreters require requalification. Start with the primary `make setup` and an accessible trusted DVC cache/owner-configured remote as described in README; a clean checkout can regenerate the seed42 dataset and `dvc add` it, verifying the pinned checksum before qualification. The model DAG intentionally fails if the verified DVC object is unavailable.

From the repository, with uv/Trivy already installed and qualification services stopped, prepare the pinned interpreter using standard-library tooling; never install Airflow into the application's `.venv`:

```sh
python3 - <<'PY'
import hashlib, json, shutil, tarfile, urllib.request
from pathlib import Path
assert shutil.disk_usage('.').free >= 25 * 1024**3
root = Path('.build/python-3.13.18')
root.mkdir(parents=True, exist_ok=True)
name = 'cpython-3.13.18+20261211-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz'
archive = root / name
url = 'https://github.com/astral-sh/python-build-standalone/releases/download/20261211/' + name
if not archive.exists():
    urllib.request.urlretrieve(url, archive)
sha = '611aa9224aa2888f72cb561e68938a16fd6fdfef92a2bbdaee439adf54b61dca'
assert hashlib.sha256(archive.read_bytes()).hexdigest() == sha
with tarfile.open(archive) as source:
    source.extractall(root, filter='data')
for item in ('site-packages/pip', 'site-packages/pip-26.3.1.dist-info', 'ensurepip'):
    path = root / 'python/lib/python3.13' / item
    if path.exists():
        shutil.rmtree(path)
(root / 'identity.json').write_text(json.dumps({'name': name, 'digest': 'sha256:' + sha}))
PY
make setup-airflow
make test-airflow  # includes fresh scans/SBOMs; starts and stops its own services
```

Use only after the documented native-library/host prerequisites have been reviewed; rerun qualification when runtime sources, locks or application implementations change. `make check` remains the full coverage gate. For the separate bounded streaming regression, enable `LG_FLINK_RUNTIME=1 LG_ONLINE_RUNTIME=1 LG_AIRFLOW_STREAM=1` on the existing Flink runtime test after its immutable image/DB gates pass. Its fixture supplies/deletes the private Redis/API/Kafka profile; it does not use a rejected inference image. No continuous service remains running after the tests.

Qualification budgets: native Airflow/metadata target3GiB aggregate RSS; container caps remain8GB aggregate; scanner cache5GiB; project40GB; local datasets<100MB; target30GB free/stop25GB. Dataset/model and streaming profiles execute sequentially. SQLite metadata, logs, datasets and registry artifacts are kept under ignored project-owned `.build`; durable source/lock identities and acceptance results are preserved here and in the roadmap. M1.5/M2 blockers and meteorjson replacement deadline **May31,2027** remain unchanged.

Streaming test isolation: execute the finite Airflow verification after the existing Redis crash/outage/replay assertions. Its watermark can advance older simulations' feature timestamps, so inserting it before those assertions invalidates their fixed-snapshot fixture. The DAG uses its own bounded consumer group; non-target historical simulations (and the preceding intentional invalid-record fixture) are rejected by the existing materializer and counted separately from the five target snapshots. Their rejection does not constitute a target financial-data failure. The failed full-suite trace was retained locally. After the ordering fix and closing read-only SQLite connections, all95 tests passed; no original replay assertion was removed or weakened.

### Accepted execution evidence (2026-12-23 local /24 UTC)

`make check` with all existing runtime opt-ins plus Airflow/streaming enabled: **95 passed,89.07% package coverage**, Ruff lint/format gates passed. A subsequent `make test-airflow` passed after the final task-cache environment adjustment. All four unchanged notebooks passed in fresh kernels. The sole test warning is the existing Starlette/httpx deprecation; notebook kernels additionally report their existing local TCP transport warning. No hosted CI result, production scheduler capacity or host OS security certification is inferred.

The final dataset/model qualification contains seven real DAG runs (six successes and the intentional failure),31 persisted task-attempt rows, including scheduler-generated failed/retried attempts. The invalid-config task exhausted both attempts and all three downstream tasks became `upstream_failed`. Repairing an actual read-only lock permitted the second attempt to succeed. Killing the scheduler and running task produced an orphan that Airflow recovered on attempt2; prior DAG/task history persisted. Separate lost-acknowledgement registry testing proves retries reuse the same MLflow runs/versions. Historical-date replay is explicit, bounded and idempotent. No SQL task states were fabricated.

| Observable | Final measurement / workload |
| --- | --- |
| Migration/start → scheduler-running / discovery | 6.39s / 6.99s |
| Dataset / model workflow completion | 13.03s / 13.42s; final runs reuse verified persistent artifacts after earlier scheduler-generated creation/training for the same source identity |
| Successful task queued → start | median6.96ms, max81.22ms; scheduling/execution overhead is development-only |
| Transient retry → workflow completion / restart → recovered workflow | 13.56s / 36.44s; configured retry delay3s, orphan recognition contributes to recovery time |
| Airflow aggregate RSS | final dataset/model1.34GiB; streaming1.37GiB; highest accepted full-suite observation1.47GiB, sampled at100ms |
| Metadata growth from empty home | SQLite958,464 bytes; whole final profile41,821,023 bytes including logs/bytecode caches |
| Streaming DAG | four scheduled tasks succeeded in53.03s;1,000 payments + marker → five newly applied snapshots, independent feature/model/API parity, verification-group lag0;43 historical non-target/invalid fixture records rejected |
| Four notebooks | 23.80s, peak573.9MiB process-tree RSS |
| Resource snapshot | repository5.08GiB (includes scanner3.35GiB, workflows40.1MiB); external shared project uv cache0.79GiB; combined5.87GiB before counting unchanged shared images. No new images built/downloaded. Workspace78.8GiB free; scanner temp0. Container peak1,518.1MiB, maximum aggregate configured container cap4.5GiB. |

Dataset DAG:3,000 default payments reconcile, with60 causal feature rows (20 per split), SHA-256 `fc4dfe35d34270ddab481e7a964922381ecbdf4a0ad2fbd4aa4880f33b32d41c`. DVC training is a separate7,200-row/6,790,573-byte dataset with the pinned checksum above (4,800 train/1,200 validation/1,200 test). Model candidates retain version1 in their isolated registry and artifact SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`. DAG C uses the existing verified inference bundle rather than automatically deploying DAG B candidates; model bytes match but registry/run identities remain distinct. Repeated ingestion/registration produces the same dataset/model identities and no extra versions/aliases.

Accepted application-source digest (sorted package `.py` bytes): `706bccc42d615f37d5ca972608101ee5f8a2329495c4276f0cc39561ded0ae24`. Final local evidence remains under `.build/m33-*`; metadata homes are retained for inspection and all owned services/temporary credential inputs were verified stopped/removed. Durable lock and scan/SBOM fingerprints:

| Evidence | SHA-256 |
| --- | --- |
| `orchestration/uv.lock` | `b19b7292327790f4d6279c3e1b4c08f9b7d71f2f79574402e969ed2a70a71694` |
| `uv.lock` | `73a716b012bfa5a3886a385aa432988bd6e8c72bb80a1eecdfe6e22f704a0d72` |
| `.build/m33-airflow-image-scan.json` | `95ff1cfb82bf082b516b4b1fce00d3800dff7edefc26756d0b70a197ca1f4540` |
| `.build/m33-airflow-image-sbom.json` | `0dcea393d5954950b723bfcebd7d18193244f84f727a80299f8ca6a52aea8d69` |
| `.build/m33-airflow-lock-scan.json` | `936a30723481ddb4b95bacbc29ab605fe154958108df54253071f9793e13c1cd` |
| `.build/m33-airflow-installed-scan.json` | `8faca841c7d90b08cb5e31aed1951d29e7fe7aad995622a6becd559ce3be3ab4` |
| `.build/m33-airflow-installed-sbom.json` | `483416757f2f2e4eb4ac1c4d78db67568ca74d0f100a2dff7872c863927936ef` |
| `.build/m33-airflow-lock-sbom.json` | `1efa9e6e4d3ae07943ab9f10a83c23baf83c3b5c4ca2d5dbf3128edaeccdc6eb` |
| `.build/m33-python-sanitized-scan.json` | `af4ea795995a6173ddf01ba1e2382a45f97fc4f0d280775d8d6b0527ee993920` |
| `.build/m33-application-lock-scan.json` | `017d50e06fe6d0a427f675e73dbddeadb0688f327f890653af59b31dea9775dd` |

Trivy0.77.0 DB2 updated2026-12-23T19:14:37Z, next update2026-12-24T19:14:37Z; DB SHA-256 `10a7ba4d87e33963b0210180cd787124f41294c980922a39081a66c39619b432`. Java DB1 updated2026-12-22T00:59:44Z, next2026-12-25T00:59:44Z; SHA-256 `24c49b65e3419417b1cf1ec7b1b150edb475cddf4f92718b282de74aa78b8a36`. Both freshness gates passed. Fresh application-lock and inherited Kafka/Flink/Redis image scans also contain0 HIGH/CRITICAL. Scanner/native-C coverage limitations above remain explicit.

## M3.4 bounded runtime qualification (2026-12-23 local)

The packages were assessed in the required A→E order, with independent packages continuing after blockers. Existing M1.5/M2 inventories were reused; unchanged rejected images were not rescanned or run. Trivy 0.77.0 used `.build/trivy` and `.build/scanner-tmp`; the workspace had 79 GiB free before profiling. Runtime evidence is local and project-owned under `.build/m34-*`.

| Package | Evidence and decision |
| --- | --- |
| A inference | Existing Bookworm image 42 HIGH/2 CRITICAL and Trixie image 53 HIGH/0 CRITICAL remain rejected. No new image candidate was built or executed in this pass. The current `Dockerfile` still includes the broad inference dependency export and OS upgrade; neither has a qualified, reproducible minimal replacement. M1.5 remains PARTIAL. |
| B Trino | Read-only CogniFlow `qualification/Dockerfile.trino-s21` shows Trino484 with stripped plugins, static Go launcher321, UBI10.1 and Java25.0.4. Existing image `cogniflow-trino:s21-20261222` was freshly scanned: Red Hat OS98 packages, Java764 packages and Go9 packages, **0 HIGH/CRITICAL** in each class. A CycloneDX SBOM was generated. In an isolated non-root, read-only-root, 3 GiB-capped memory-catalog container, `/v1/info` reported Trino484 ACTIVE. Actual CREATE SCHEMA/TABLE, INSERT and SELECT preserved BIGINT 9,007,199,254,740,993 cents exactly. Sampled memory was 594.3 MiB. The task-owned container was stopped and removed. This qualifies only basic local SQL, not the existing Gold query set, Delta connector, metastore, restart persistence or financial parity; M2.2 remains PARTIAL. |
| C MinIO | Read-only CogniFlow `qualification/Dockerfile.minio-s24` identifies genuine AGPLv3 source `RELEASE.2025-10-15T17-29-55Z`, revision `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a`, built with Go1.24.8 in a scratch runtime. The existing `sha256:7368c8a6c119cd37af91e581de5513fe2cfecf9c4d871a959813e999c88b8a9e` image's fresh Go-binary scan covered 243 packages and found **75 HIGH/7 CRITICAL**, including MinIO advisories. It was not executed. Upstream says OSS MinIO is end of life and its GitHub repository is archived; the maintained AIStor product has separate licensing. No acceptable maintained, security-qualified genuine distribution was established. M2.0 remains PARTIAL. |
| D Spark/Delta | Prior Spark3.5.5/Delta3.3.2 and Spark4.0.5/Delta4.0.1 images remain rejected at154 HIGH/5 CRITICAL and1012 HIGH/61 CRITICAL; unchanged artifacts were not rerun. Apache Spark4.2.1 documents Java17/21/25, Scala2.13 and Python3.10+. Google Managed Spark4.0 documents Spark4.2, Java25, Scala2.13, Delta4.4 and Python3.13. That is a managed compatibility candidate only: no cloud provisioned, image digest/scanner inventory available here, no local Spark/Delta writer execution. Hadoop/S3A/AWS-SDK exact versions, Trino protocol parity and security qualification remain open. M2.1 remains PARTIAL. |
| E integration | The required historical chain is blocked by C/D and missing qualified Delta/metastore interoperability in B. The existing M3.0–M3.3 streaming and orchestration PASS evidence remains within its original scope; the newly requested qualified inference-container leg was not executed because A is blocked. No integrated M3.4 PASS. |

Scanner coverage: the Trino scan identifies Red Hat OS, JAR and Go launcher packages; it does not prove every copied native JDK component has vendor CVE coverage. The MinIO scratch image has no OS packages but its compiled Go module inventory is scanned. No vulnerability was suppressed. Candidate identity and security evidence must be refreshed before future use.

Sources: [MinIO upstream archive](https://github.com/minio/minio), [MinIO OSS support statement](https://www.min.io/pricing), [Spark4.2.1 requirements](https://downloads.apache.org/spark/docs/4.2.1/), [Google Managed Spark4.0 stack](https://cloud.google.com/blog/products/data-analytics/whats-new-in-managed-service-for-apache-spark-4-0), [Trino Delta connector](https://trino.io/docs/current/connector/delta-lake.html), [Delta compatibility matrix](https://docs.delta.io/releases/).

M3.4 reproducibility fingerprints (SHA-256): Trino image `sha256:a2a3151903663b9ac0a8e4079984562a52e87a2dd7df3ec4085126a5946d9b49`; `.build/m34-trino-scan.json` `09fdccf9a0f167f1213e084f4f813e749af968803590261f793c28d7a0bffb42`; `.build/m34-trino-sbom.json` `f81868b324b427696da0143b3ca8904f1512d1de5ae2058e5b74c5df2ee99ebb`. MinIO scan `6fd33177d26a6c46cf8be123f43401e3d443ba3d50272121bd59ec67fa188c84`; SBOM `f5ac6dd4285491a3ce78229cbc239de46caf8fecfa6766398debab598fdef72c`. Both used the existing fresh Trivy DB/Java DB identities recorded above. Actual Trino memory-catalog run: ACTIVE startup, CREATE SCHEMA/TABLE, two-row INSERT, SELECT returned `bank_a=9007199254740993`, `bank_b=7`; no Delta persistence claim. One initial launch failed because read-only root did not provide a writable PID directory; the corrected run mounted only project-owned `/data/trino`. No application code changed.

Verification: `make check` 89 passed/6 opt-in runtime skips, 86.79% coverage, Ruff lint/format passed; all four notebooks passed in fresh kernels; `git diff --check` passed. Runtime-integrated tests were not rerun because the required A/C/D runtimes were rejected or unavailable; this is an explicit M3.4 acceptance gap. Disk remained about79 GiB free, repository about5.1 GiB, scanner cache under5 GiB, and no M3.4 container remains. The selected Trino container was capped at3 GiB and sampled at594.3 MiB. These are local bounded measurements, not production performance evidence.

## M4.0 — offline GCP infrastructure preparation

**M3.8 actual Delta–S3–Trino path (2026-12-24), PARTIAL:** no deltalake/pyarrow/duckdb/pyspark package exists in the lock/environment. Reused Trino484 itself as the Delta writer, avoiding new runtime/dependencies. Both exact M3.7 image IDs were freshly scanned with Trivy0.77.0 HIGH/CRITICAL exit1 gate before execution; both passed0 HIGH/CRITICAL. Scan hashes `.build/m38/trino-scan.json` `e31da4f2f1c44576b18272485f30f73f5093c0cb53bd3c2fecb94a3ac417fa68`, `s3-scan.json` `fff4a35f51a1b234c3c16fc1eb2f35b6f350dacb0c7a34a1bb6b8aa673c720f9`. Prior full SBOM identities remain valid for these unchanged images. Context7 served exact484 Delta connector registration/metastore documentation. Trino's file metastore is available in this image, but is used here only for a disposable development test rather than production metadata-service qualification.

Isolated catalog configuration: `connector.name=delta_lake`, `hive.metastore=file`, `hive.metastore.catalog.dir=s3://liquiditygraph-m38/metastore`, `fs.native-s3.enabled=true`, endpoint `http://liquiditygraph-m38-s3:8333`, region `us-east-1`, path-style access true, disposable qualification credentials, and register-table procedure enabled. Startup warns that `fs.native-s3.enabled` is deprecated in favor of `fs.s3.enabled`; the tested property is still accepted in484. An initial `file:///data/trino/metastore` failed with explicit unsupported-filesystem diagnostics because only native S3 was enabled; switching only the catalog location to S3 resolved it. This is not an authorization to use test credentials or plaintext storage in deployment.

Actual SQL: `CREATE SCHEMA delta.finance WITH (location='s3://liquiditygraph-m38/finance')`; `CREATE TABLE delta.finance.payments (event_id VARCHAR, amount BIGINT) WITH (location='s3://liquiditygraph-m38/finance/payments')`; INSERT `('a',9007199254740993),('b',7)`; ordered SELECT returned those exact integers. UPDATE b→8 committed and SUM returned9007199254741001. A second Delta table `silver(event_id VARCHAR,timestamp TIMESTAMP(6),sender VARCHAR,receiver VARCHAR,amount BIGINT,outcome VARCHAR)` used the five existing analytics fixture rows including an exact duplicate, rejected payment and future boundary event. All four existing `analytics.query` contracts (flows/counterparties/concentration/stress) matched independent SQLite results over the same interval. Trino DECIMAL JSON strings were normalized to float solely for ratio comparison; BIGINT results stayed integers. Expected SQL/outputs hash `.build/m38/expected.json` `3848bebbf7f6f87d22ec41ceb6d5e43b130fa71b1fa14b8812e81404284ced5e`.

Both services were restarted against the same object/catalog state without rewriting. Payment rows and all four Gold queries remained consistent. Persisted `_delta_log/00000000000000000000.json` and later commits plus metastore `.trinoSchema` objects were inventoried with SHA-256; object inventory hash `e72df3cfb6239dc7a9aa855fabfa3ffc865aba79d78faa89f2776dcaa5974583`. A verification assertion wrongly expected `.parquet` suffixes; Trino data files use generated suffixless names. Explicit Parquet magic/footer/schema verification remains open, so no independent format-compliance assertion is made. A controlled stop of S3 caused a query to wait and later complete on backend recovery; bounded fail-fast diagnostics were not established. Scripts, query outputs, catalog and logs remain in ignored `.build/m38`; a durable automated reproduction harness is still needed before PASS.

Trino capped3GiB/2 CPU, SeaweedFS768MiB/1 CPU; observed samples673MiB and103.8MiB respectively (not peak measurements). Evidence/persistent scratch3.4MiB; no heavy images built or downloaded. All task containers and isolated network were stopped/removed. Full `make check` passed92 tests/6 opt-in skips,86.79% coverage; Ruff/whitespace passed. No notebook changes. Ponytail minimized services, Superpowers verification guided SQL/restart/error checks, Context7 resolved484 connector behavior; Trail of Bits unavailable. Genuine MinIO, inference and local Spark remained deferred. M4 deployment remains blocked; next work should automate this exact fixture and close format/outage/production-metastore limitations.

**M3.7 bounded data infrastructure evidence (2026-12-24):** reused existing experimental `cogniflow-seaweedfs:s21-20261222`, exact Linux amd64 image ID `sha256:6b131a5c6c7634c3dc0e0e92ed8412d54c5c84975209afdbb4ecb36003df46ec`; actual `weed version` reports4.50. Trivy0.77.0 scan covers17 Alpine3.24 OS packages and Go binary inventory:0 HIGH/CRITICAL,2 MEDIUM. CycloneDX generated; scan SHA-256 `a5da11cd2466fe3007600ada9d3d54c1a1c5a352920a8d027f1cc96d10fb0ea9`, SBOM `05220587d8200679a0b90d6f4a3a342ede170e70a682830d64b94ead77858b4d`, files under ignored `.build/m37`. SeaweedFS is an experimental backend, not genuine MinIO or an approved course substitution. Maintenance status was not independently re-established in this bounded pass.

Actual disposable command used the exact image ID with `mini -dir=/data -admin.ui=false`, project-owned data bind,768MiB memory/one CPU cap and only127.0.0.1:18333→8333 published. Initial startup failed because the non-root image could not write the host-owned directory. Making only this disposable scratch directory writable permitted startup; a deployment must instead provision correctly owned restricted storage. Boto3 created bucket `liquiditygraph-m37`, PUT/GET/LIST `bronze/precision.json` containing `{"amount_cents":9007199254740993}` and compared exact bytes; list count1. Docker process restart followed by GET matched the same bytes. Test used disposable literal qualification credentials against the local endpoint; this does not qualify authentication/TLS. Container `liquiditygraph-m37-s3` was stopped and removed, data evidence retained under `.build/m37/seaweed-data`; total new evidence/data2.6MiB, disk79GiB free. No peak RSS or throughput claim is made.

Trino exact prior ID `sha256:a2a3151903663b9ac0a8e4079984562a52e87a2dd7df3ec4085126a5946d9b49` was rescanned without execution:0 HIGH/CRITICAL,4 MEDIUM/1 LOW, Red Hat98 packages plus Java/Go inventory. Scan hash `29a8419f0dc6ef3bc748ffb9088c123adfd6a5b2809d8d97e92438d4664b811f`; prior SBOM remains referenced in M3.4. No new Delta fixture writer or persistent metastore was introduced; Trino native S3/Delta registration, Gold parity and restart are still open. The S3 object check is not Bronze/Silver/Gold transactional qualification or Delta log atomicity evidence. `make check` passed92 tests/6 opt-in skips with86.79% coverage, including existing independent financial and analytical contract tests; Ruff and whitespace passed. Inference, genuine MinIO and local Spark remain deferred with their original security evidence. M3_7_PARTIAL permits a separately authorized Delta/catalog integration milestone; M4 deployment remains blocked.

**M3.6 targeted Alpine remediation — BLOCKED (2026-12-24):** no build was performed because the locked native dependency path is incompatible with the existing binary-only reproducibility contract. The immutable Alpine candidate and SBOM remain those recorded in the inference follow-up below, with22 HIGH/0 CRITICAL; no new scan or functional result is claimed. OS findings are BusyBox1.37.0-r31 (including busybox-binsh/ssl_client; fixesr32/r33/r35 across three advisories, all addressed by r35), OpenSSL libcrypto3/libssl3 3.5.9-r0 (fixes3.5.9-r2/3.5.10-r0), SQLite3.53.4-r0 (fixes3.54.1-r0/r1). Python findings in candidate inventory are msgpack1.1.2 (fixes1.2.1/1.2.3), setuptools70.3.0 (fix78.1.1), urllib3 2.7.0 (fix2.8.0). These installed-version/fix pairs come from the existing Trivy report; they do not prove complete upstream affected ranges. Setuptools CVE-2025-47273 is independently confirmed by the CVE record and GitHub advisory as affecting versions below78.1.1; msgpack's advisory describes reuse of Unpacker after an error. Authoritative x86_64 Alpine package pages were unavailable during this review, so target package availability is not established merely by scanner FixedVersion fields. References: https://www.cve.org/CVERecord?id=CVE-2025-47273 ; https://github.com/advisories/GHSA-5rjg-fvgr-3xxf ; https://osv.dev/vulnerability/GHSA-6v7p-g79w-8964 . No vulnerability was dismissed or suppressed.

The inference group pins scikit-learn1.10.0 and requires Python3.14. `uv.lock` includes compatible x86_64 CPython3.14 musllinux wheels for NumPy2.5.5, SciPy1.18.1 and pydantic-core2.50.5, but **none for scikit-learn1.10.0**. Current Dockerfile uses `--only-binary=:all: --require-hashes`; a glibc manylinux scikit-learn wheel cannot satisfy Alpine musl. Source-building scikit-learn would introduce a new compiler/native-library toolchain and artifact provenance qualification, exceeding targeted package remediation. Candidate Python-package findings also require verification against actual image filesystem inventory because the earlier remote scan warned of third-party SBOM use. No compatible fully remediated candidate has been established, so no disposable build or smoke execution was justified. Preserve mandatory inference security gating while independently reporting unit, DVC, notebook and Helm checks.

Stable fallback: retain the separately qualified native localhost inference path for bounded development and pause container release until a maintained glibc Python3.14 runtime and its required shared libraries pass a complete scan with the existing locked wheels and trusted bundle. If cloud serving is required first, treat a managed serving runtime as a separate design/qualification proposal with vendor inventory, model ABI and security evidence; it is not authorized or qualified here. M4 offline Terraform/Helm preparation retains its prior scope, but application deployment and integrated runtime remain blocked. M3_6_BLOCKED does not revoke independent local qualifications or create a security exception.

Inference security follow-up (2026-12-24, source06b1a42): hosted run10 reported53 HIGH/0 CRITICAL and correctly skipped smoke execution. The full existing local Trixie scan `.build/r1-scan.json` (SHA-256 `cf520820c62d37a8cb9f466fcc35a83977a4ce6c8b9f4f59b0f52ae87a48e2f6`) identifies image configuration ID `sha256:7896f218d73163ae8fff7bce28cdb7960f99c6b3f89f4301cc753ec3bf00f9a3`. All53 HIGH findings are Debian13.8 OS inventory; Python package HIGH/CRITICAL count0. Affected package paths are inherited base/runtime packages: util-linux family2.41.5-0+deb13u1, dpkg1.22.22, libacl1 2.3.2-2+b1, glibc2.41-12+deb13u6, ncurses6.5+20250216-2, SQLite3.46.1-7+deb13u2, systemd257.13-1~deb13u1 and perl5.40.1-6+deb13u1. No fixed versions appear in that evidence. This local scan is not the hosted image's complete report; hosted package-level equivalence is not independently proven.

One distinct maintained candidate was resolved without execution: official Python3.14.10-alpine3.24, index `sha256:5862d971d1f0ae26b258cefa4e893556b1d3aba81bd2ff30888704ad378bab67`, linux/amd64 manifest `sha256:76c65fc8c52c4d375e958298d9f66198b8fb6b06416c0e5500bf710c19cbaa77`. Trivy0.77.0 remote scan reports22 HIGH/0 CRITICAL (Alpine3.24.4). OS fixes listed: BusyBox1.37.0-r31→r35; OpenSSL3.5.9-r0→3.5.10-r0; SQLite3.53.4-r0→3.54.1-r1. Python inventory fixes: msgpack1.1.2→1.2.3, setuptools70.3.0→78.1.1, urllib3 2.7.0→2.8.0. These are candidate-image inventory findings, not changes to the application's locked inference group. The remote scan warns of third-party SBOM use, so package coverage must be confirmed from an actual pulled image before qualification. Generated scan/SBOM hashes are `850278f5cb7682164790e53f2865acfbd96e5488cb2e8ab24295051f11a86587` / `438e320229b2f13b9fd1a21a08c16df3a563d7c208f7e2429fbcca27ba68eda1` under `.build/inference-remediation/`. Candidate rejected without execution or build. Alpine musl also requires musllinux wheels for all locked native inference dependencies; existing manylinux wheels cannot simply be copied. Context7 official-image documentation confirms this ABI boundary but has no exact3.14 version index. No application/model/DVC files changed. No image qualified; no functional smoke tests were permitted. Additional scan reports occupy472KiB; free disk79GiB. Preserve the inference BLOCKED gate pending a complete, fixed immutable candidate and wheel/bundle/runtime verification.

`infra/terraform` is one root module pinned to Terraform 1.15.9 and Google provider 7.20.0, with a committed provider lockfile. It selects an existing project and existing billing account via required variables; neither is assumed or created. The offline configuration declares seven APIs, a dedicated VPC/subnet with Pod and Service secondary ranges and Private Google Access, a zonal GKE Standard cluster, one separate E2 node pool (autoscale one to two nodes, 30–50 GiB disks), a Docker Artifact Registry repository and a private GCS artifact bucket. Labels identify project, development environment and Terraform ownership. The cluster has private nodes, an administrator CIDR allowlist, Shielded Nodes, node repair/upgrade, network policy and sampled subnet flow logs. No application ingress/load balancer, GPU, NAT or managed Spark job is declared. The Google APIs reachable with Private Google Access are the intended artifact path; external package downloads from private nodes would require a separately reviewed egress design. This configuration is development preparation, not a qualified deployment or an assurance that course workloads fit the pool.

IAM is additive and narrow: the GKE node service account can write logs/metrics and read only this Artifact Registry repository; a separate workload service account can read only the artifacts bucket. `roles/iam.workloadIdentityUser` permits only `liquiditygraph/artifact-reader` Kubernetes identity to impersonate that workload service account. No project Editor role, broad object Admin role, embedded credentials or service account keys are used. The bucket enforces uniform bucket-level access and public-access prevention, uses Google-managed at-rest encryption, enables versioning, retains soft-deleted objects for seven days and deletes live objects after 30 days. Artifact Registry retains five recent versions and deletes old versions after 30 days. Trivy's single remaining LOW finding requests a customer-managed encryption key; adding KMS infrastructure and key administration was deferred for this minimal development profile. Regulatory or owner requirements may change that choice before live use. Flow logs and system logs incur possible charges; logging export retention has not been separately configured because no logging sink is declared.

The `google_billing_budget` declares a USD 200 project-filtered alert with 50%, 75%, 90% and 100% thresholds against an explicitly supplied billing account. This is an **alert, not a hard cost cap**. The prospective USD 300 trial is split into at most USD 200 planned exposure and USD 100 reserve. A live project requires owner review of its billing status, quota, actual regional rates and a time-limited run window before any plan/apply. Current [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) lists USD 0.10 per cluster-hour and a USD 74.40 monthly free-tier credit for eligible zonal clusters; for a proposed 100-hour development window the gross management fee would be USD 10 before applicable credits. Node VM, balanced disk, GCS operations/storage, registry storage/egress, network and telemetry add charges and cannot be totaled reliably without verified SKU rates and workload volume. [Artifact Registry pricing](https://cloud.google.com/artifact-registry/pricing) gives the first 0.5 GiB-month free, then USD 0.000136986 per GiB-hour. The USD 200 budget is a planning ceiling requiring human shutdown before it is reached; there is no automatic enforcement here. No cost or trial credit was consumed by M4.0.

**Protected state and teardown:** `init -backend=false` is for offline validation only. The Terraform root declares an empty GCS backend block, so normal live initialization requires explicit backend configuration. A future authorized deployment must first create and independently secure a dedicated state bucket with versioning, restricted IAM and retention, then supply its bucket/prefix out of band. Local `.tfstate`, `.tfvars` and plan files are ignored; no secrets are committed. Before any authorized `apply`, choose a concrete project, billing account, restricted admin CIDR, region/zone, machine type and node window; review a live plan and the cost estimate. Teardown in the approved environment would first remove workload data/Helm resources after export, then use a reviewed Terraform destroy against the protected state, verify GKE nodes, disks, registry, bucket versions/soft-deleted objects and billing alerts, and inspect remaining charges. The artifact bucket's `force_destroy=false` intentionally prevents silent destruction of stored artifacts. No such action is authorized here.

**Managed Spark candidate:** Google's [runtime 4.0 component table](https://docs.cloud.google.com/managed-spark/docs/concepts/versions/spark-runtime-4.0) lists subminor 4.0.1 with Spark 4.2.0, Java 25, Scala 2.13.17, Python 3.13 and GCS connector 4.0.7; the [release description](https://cloud.google.com/blog/products/data-analytics/whats-new-in-managed-service-for-apache-spark-4-0) names Delta Lake 4.4.0. It is a future **candidate**, not a locally scanned/runtime-qualified substitute for Spark/Delta. The project currently requires Python 3.14, so a compatible isolated Spark entry point would need qualification. The dedicated subnet has Private Google Access; a future batch needs explicit network settings, staging/temp bucket policy, GCS read/write IAM and an approved execution identity. Google's [serverless IAM guide](https://docs.cloud.google.com/managed-spark/docs/concepts/personas-and-serverless-iam-roles) distinguishes submitting principal permissions from workload storage permissions; no Dataproc roles are granted in this module because no job is declared. [Managed Spark pricing](https://cloud.google.com/products/managed-service-for-apache-spark/pricing) bills per second by DCU, shuffle and optional accelerators; runtime duration/shape is unknown, so no fabricated total is included. Trino 484's native Delta connector requires an actual table/catalog and compatible protocol; neither Trino interoperability nor a GCS Delta fixture has been executed. The maintained service's opaque image/SBOM and JVM package inventory require vendor security evidence and an actual later runtime test. No service activation or billing occurred.

GCS is designated for cloud artifacts only. Genuine MinIO remains a separate course requirement blocked by the archived OSS distribution and 75 HIGH/7 CRITICAL findings in M3.4. Substituting GCS for course-required MinIO needs explicit instructor approval. M3_4_PARTIAL and prior image rejections remain unchanged. M4.0 does not establish Kubernetes or Terraform deployment readiness; Helm begins only after separate authorization.

## M4.1 — offline Helm packaging

`charts/liquiditygraph` is one chart. `profile` selects `none`, `streaming`, `ml-lifecycle`, `historical-batch` or `inference`; every component also requires its own explicit activation. The four non-enabled profile renders contain no resources; the enabled streaming fixture is rendered separately for contract checks. The streaming profile renders Kafka, Flink and Redis only when their individual flags, a storage class, pullable digest references and dependent inputs are supplied. All other component flags fail on render. Example offline render: `helm template lg charts/liquiditygraph --set profile=streaming --set components.kafka=true --set storageClass=standard-rwo --set images.kafka=REGISTRY/IMAGE@sha256:DIGEST`. A syntactically valid digest is insufficient evidence: the actual registry manifest, architecture, signature/SBOM, scanner result and its relationship to the qualified local image ID require a separate promotion gate. Test-only `registry.example.invalid` references must never be deployed.

Qualified **local image IDs** carried in pod annotations for comparison are Kafka4.4.0 `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb`, Flink1.20.5/Java17/connector3.4.0-1.20/Kafka client3.9.2 `sha256:793c51d71d4336c4e0ce2dc92e72692c4a36c966e548188da72187373d4334f5`, and Redis7.4.12 `sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097`. Image IDs are configuration digests, not OCI registry manifest digests. The Airflow3.4.0 qualification was native Python3.13.18 with local SQLite; the CogniFlow image ID in prior evidence is not a qualified LiquidityGraph Kubernetes runtime. Airflow and MLflow need their own scanned image, PostgreSQL metadata endpoint via external Secret, suitable artifact access and application/DAG packaging before manifests can activate. The values record only Secret names and artifact bucket, no credentials or artifacts. Materializer needs a qualified application image. Inference image remains security rejected; MinIO remains genuinely required and rejected; Spark remains a managed candidate only; Trino's Delta/Gold/restart gates remain open. No self-managed Spark, object-store substitute or public service is rendered.

Kafka is a one-broker KRaft StatefulSet with 5 GiB retained `ReadWriteOnce` log claim, bounded 512 MiB heap, 60-second shutdown grace, internal headless DNS and startup/readiness TCP probes. Redis is a one-instance StatefulSet with 1 GiB retained `ReadWriteOnce` claim, AOF `appendfsync always`, 256 MiB no-eviction cap and an externally supplied `redis.conf` Secret containing authentication/ACL configuration; probes check only TCP reachability. Flink includes one JobManager and one TaskManager (one slot, parallelism one), a 5 GiB `ReadWriteMany` checkpoint claim at `/state`, and a one-shot job submission using the existing financial JAR and Kafka topics. The Java job itself retains externalized checkpoints, stable operator identities and at-least-once Kafka output. The submission Job has no upgrade-safe duplicate-job detection; it must not be enabled in a continuous release process until job identity, restart-from-checkpoint and cancellation behavior are qualified on Kubernetes. A GKE-compatible `ReadWriteMany` storage class is **not** established by the M4.0 disk configuration, so Flink remains blocked for live use. PVCs are retained after Helm uninstall; an authorized teardown must inspect/export data and delete them explicitly. Cloud recovery is untested.

Rendered streaming resources: 3 dedicated service accounts (no API token mount), 3 internal headless services, 2 StatefulSets, 2 Deployments, 1 submission Job, 1 Flink PVC plus 2 StatefulSet claim templates, and 2 network policies. No RBAC roles are granted because these processes do not need Kubernetes API access. Optional GKE Workload Identity annotations are configurable per service account; they grant no IAM permissions by themselves. The default-deny policy allows namespace-local chart pod traffic and DNS egress; no public ingress, privileged container or embedded Secret is declared. All containers run non-root with dropped capabilities, no privilege escalation and RuntimeDefault seccomp. Read-only roots remain unresolved: static Trivy reports five HIGH KSV-0014 findings across the two StatefulSets, two Deployments and Job. Existing images have writable runtime paths, and changing them without a Kubernetes runtime check would be unqualified. Internal Kafka remains PLAINTEXT, and Redis is configured by a Secret; network isolation and transport authentication must be qualified before cloud activation.

Requests for full streaming render (including temporary submission Job): Kafka 250m/768 MiB; Flink JobManager 250m/1 GiB, TaskManager 250m/2 GiB, submit Job 100m/512 MiB; Redis 100m/384 MiB. Total **950m CPU / 4.625 GiB memory** while submission runs, then **850m / 4.125 GiB**. Limits total 4 CPU / 7 GiB with Job, 3.5 CPU / 6 GiB thereafter. Persistent requests total 11 GiB (5 Kafka, 5 Flink, 1 Redis), excluding storage replication, snapshots and ephemeral logs. These are chart settings, not measured Kubernetes use. M4.0 proposes one or two e2-standard-2 nodes (each 2 vCPU/8 GiB gross, 30–50 GiB disk). One node's allocatable capacity is lower after Kubernetes/GKE reservations and system pods; without measured allocatable capacity, PVC topology and GitOps/monitoring overhead, even one-node streaming fit is **unproven**. Two nodes do not solve the missing RWX storage or image provenance. The other profiles have zero active requests/storage today because they have no runnable workloads; future budgets must be calculated before activation. Run profiles sequentially within the 8 GiB aggregate local container ceiling, not as a full stack.

Offline checks: Helm 4.3.0 lint and render, chart JSON schema negative tests, selector/secret/image/resource tests and Trivy 0.77.0 config scan on rendered YAML. The complete test-only scan found five HIGH writable-root, five MEDIUM untrusted-registry (`example.invalid`) and 15 LOW findings; none were suppressed. Registry MEDIUM findings stem from deliberately unusable test references and must be replaced with reviewed Artifact Registry digests before any promotion. Local `kubeconform` was unavailable; a pinned v0.8.0 project-local install failed because the sandbox cannot reach `proxy.golang.org`, so no Kubernetes API schema validation is claimed. `make check` passed 92 tests with six opt-in skips and 86.79% Python coverage; Ruff lint/format and `git diff --check` passed. No cluster contact, Helm install/upgrade or cloud call occurred. M4_1_PARTIAL is a packaging status, not deployment readiness; close the open image, storage, security and schema gates before M4.2 promotion design.

**M4.1-R1A writable-root remediation:** all five rendered containers now set `readOnlyRootFilesystem: true`. Kafka retains `/var/lib/kafka/data` on its 5 GiB PVC and receives a 128 MiB `/tmp` `emptyDir`; Flink JobManager/TaskManager retain `/state` on the existing 5 GiB PVC and receive 128 MiB `/tmp` scratch per pod; the submission Job receives 128 MiB `/tmp`; Redis retains `/data` on its 1 GiB PVC, reads its external Secret at `/etc/redis`, and receives 64 MiB `/tmp`. Pod UID/GID and fsGroup stay 1000, so these writable mounts have the same ownership contract as the existing workloads. Container ephemeral-storage limits are 256/512/512/256/128 MiB for Kafka/JobManager/TaskManager/submission/Redis respectively. Existing KRaft log, Flink checkpoint and Redis AOF paths were preserved. No image was executed in Kubernetes, so runtime filesystem compatibility and recovery remain deployment gates. The current complete rendered Trivy scan has **zero HIGH, five MEDIUM test-registry and 15 LOW** findings; no finding was suppressed. The historical M4.1 scan above remains its original evidence.

**M4.1-R1B schema validation:** `make helm-schema` uses the verified local kubeconform 0.8.0 Linux amd64 binary (release archive SHA-256 `9bc2bffbf71f261128533edaf912153948b7ff238f9a531ae6d34466ec287883`). Terraform selects the GKE Regular channel rather than a fixed patch; Kubernetes 1.35.0 is the offline schema target, not a prediction of the eventual cluster patch. The seven files came from `https://raw.githubusercontent.com/yannh/kubernetes-json-schema/d1c4696e4196b30341bd6831f1eaead0585ce936/v1.35.0-standalone/` at immutable commit `d1c4696e4196b30341bd6831f1eaead0585ce936`. Locally calculated SHA-256, in Deployment/StatefulSet/Job/NetworkPolicy/PVC/Service/ServiceAccount order: `e0f5e5486bc14dd2771d5b9e99fa9792d5d8ef7dfd6ac1a2ed91d91e22617c3c`, `00026588a76edd429779946603d2b5ea498f46fa155fe171436683fe84ea9606`, `85513da9dd232628b4a939ca7d90de3c4e33f6b2696d1a3884149f01507bb614`, `be560a81ffc57089b397fad50b7fc31d78ae3fc78f932fb14f2889b3d48acbe5`, `da8ccc9843c287e6fbbb6ef18c51816eaa98e71f556f2b7ec39858fdb04b0507`, `271470f6d48b52dcd3c30bdf567d032e3a36e63b9c8d55e0af5cc02121c928b3`, `bb601bf7cb05c10fbd5b4ade4d8b9c1467bf342d82e53cc2d8db0c9e7dde5bbf`. These hashes are local calculations, not upstream checksum attestations. The source files are preserved; the command derives temporary strict copies by closing declared object property sets, maps each rendered kind to its exact schema path and uses kubeconform `-strict` without missing-schema skips. Six renders yielded 14 validated resources, zero invalid/errors/skipped. A Service with an unknown spec field and a duplicate `kind` key were both rejected. The empty profiles have zero resources. The ignored `.build` files must be provided or reacquired from the pinned source before rerunning on another host. This is offline contract validation only.

**M4.1-R1C image, checkpoint and capacity review:** image annotations are local Docker configuration IDs, not registry manifest digests. Kafka4.4.0 local ID `aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` has source recipe/revision in the M3.0 qualification, a fresh Trivy0.77.0 scan with0 HIGH/CRITICAL, and 165-component CycloneDX inventory. Flink1.20.5 local ID `793c51d71d4336c4e0ce2dc92e72692c4a36c966e548188da72187373d4334f5` has recipe/source in M3.1, zero HIGH/CRITICAL in its final scan, and 203-component SBOM. Redis7.4.12 local ID `301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` has its binary SHA-256, source recipe and enriched CycloneDX evidence in M3.2, with zero HIGH/CRITICAL. The chart requires user-supplied OCI manifest digests but does not currently bind those references to the listed local IDs or scan/SBOM evidence; Artifact Registry publication and remote digest verification remain gates. The only `example.invalid` references are in offline tests.

Flink checkpoints currently use `file:///state/checkpoints` on the shared PVC; the Java job enables 2-second checkpoints and retained externalized checkpoints. No savepoint URI is configured. A GCS URI contract can use `gs://<bucket>/<prefix>` only after adding a compatible Flink1.20 filesystem plugin (GCS connector/plugin version, transitive dependencies, security inventory and license still require exact qualification); the present image has no verified GCS filesystem plugin. Configure checkpoint and savepoint directories together with bucket-scoped object permissions for the annotated Kubernetes service account, via GKE Workload Identity Federation and the existing narrow artifact-reader service account only if its bucket role is confirmed to permit required object reads/writes. Actual recovery, retention and IAM behavior need authorized cloud runtime tests. Keep `file:///state/checkpoints` for local development. Do not activate GCS mode before a separately qualified image.

Terraform permits e2-standard-2 or e2-standard-4, 30–50 GiB boot disks, one minimum and two maximum nodes. e2-standard-4 nominally provides 4 vCPU/16 GiB per node. Planning estimate reserves 0.5 vCPU/2 GiB per node for GKE/system workloads, leaving about3.5 vCPU/14 GiB one-node and7/28 two-node before DaemonSets and eviction thresholds. Streaming chart requests total950m CPU/4.625 GiB during submission and850m/4.125 GiB after; limits total4 CPU/7 GiB and3.5 CPU/6 GiB respectively. PVC requests are11 GiB: Kafka5, Flink5, Redis1. PVC topology can constrain placement; Flink still requires an unqualified RWX class. One node leaves roughly2.55 vCPU/9.4 GiB after steady streaming requests; two nodes leave6.15/23.9. Reserve at least500m/1Gi for future Argo CD and1 CPU/2 GiB for observability, plus system overhead. Streaming plus these reserves is feasible by nominal requests on one e2-standard-4; historical/ML/inference profiles currently render no runnable workloads, so no coexistence claim is made for them. PVC zones, scheduling, GKE allocatable capacity and burst limits remain untested. Two nodes remain the maximum; no capacity increase is authorized.

GitHub Actions reproduction must pin kubeconform0.8.0, fetch only the seven schema files from the immutable commit above, verify each recorded SHA-256 before validation, install Helm at the chosen pinned version, and run `make helm-schema`, `helm lint charts/liquiditygraph --strict`, Helm contracts and `make check`. Schema hash values above are generated locally; CI must compare against these committed expected values and fail closed on mismatch. No GitHub Actions workflow change or hosted run is included in this milestone.

**Local publication preparation (2026-12-24):** CI now installs Helm4.3.0 using its upstream archive SHA-256, installs kubeconform0.8.0 using the release checksum above, retrieves only the seven required schemas from commit `d1c4696e4196b30341bd6831f1eaead0585ce936`, verifies each local SHA-256 listed above, then runs Helm lint and `make helm-schema`. Existing pinned action SHAs, workflow-wide `contents: read`, and test/notebook-before-build ordering remain. The separate manually dispatched approved-release job only stages and scans a local image; no publish/deploy action exists. DVC-dependent notebook CI regenerates the deterministic seed-42 7200-row dataset, verifies pointer MD5 `273d71200441a40511ed6255e1c34454` and size `6790573`, configures the tracked default remote name `local` to a runner-owned directory through ignored `.dvc/config.local`, sets a runner-owned cache, runs `dvc add` and `dvc push`, then `make check` and fresh-kernel notebooks. A clean-source reproduction confirmed `dvc get . data/training.jsonl` restores the pushed object with MD5 `273d71200441a40511ed6255e1c34454`, SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`, 6790573 bytes and 7200 rows. This is runner-local synthetic-data transfer, not external DVC restoration qualification. The downstream notebook run registered logistic version1 and exact bundle export succeeded. A bounded Trivy0.77.0 secret scan of tracked working files found zero findings; an independent reachable-Git-object scan covered336 unique reachable objects and found no private-key markers, GCP private-key fields, GitHub token patterns, AWS access-key patterns or high-entropy credential assignments. The scan did not inspect unreachable objects or establish absence of all secret formats. Routine publication status, remote authentication and visibility remain unverified offline.

Offline evidence: `terraform fmt -check`, `terraform init -backend=false`, `terraform validate`, and three mocked-provider plan-only tests passed. The tests assert private administrative CIDR, node/disk/machine bounds, bucket public-access controls, narrow storage/registry roles and the USD 200 alert; public CIDR and a three-node pool are rejected. Trivy configuration scanning reported zero HIGH/MEDIUM, one LOW customer-managed-key recommendation as described above. Existing `make check` passed: 89 tests, six opt-in runtime skips and 86.79% coverage; Ruff passed. `git diff --check` passed. No live plan, apply, GCP API project lookup or resource provisioning occurred. The pinned provider download used about 127 MiB locally; the workspace still had about 79 GiB free.

## M3.9 — reproducibility and operational reliability

**M3_9_PARTIAL (2026-12-24):** added `tests/test_trino_delta_runtime.py` and `make test-trino-delta-runtime`, an opt-in, two-run harness with unique disposable networks and storage directories, explicit readiness/query deadlines, Trino REST cancellation, machine-readable JSON reports, resource sampling, deterministic Gold fixtures, Delta log and PyArrow file verification, update/restart checks, storage/Trino outage and invalid-catalog checks, and cleanup assertions. `pyarrow==27.0.0` is in a separate locked `qualification` group; ordinary `make check` still skips this test without Docker and does not import PyArrow. Context7 was used for Trino 484 REST query lifecycle/cancellation and native S3 catalog documentation. Ponytail kept this to the existing images/connector and current analytics contracts; Superpowers systematic-debugging and verification gates were applied. Trail of Bits skill was unavailable. No Graphify or diagram work was needed.

Before the harness could start a container, Trivy0.77.0's expired vulnerability database was refreshed (about149 MiB); the expired Java DB was also refreshed (about974 MiB). Fresh OS, Go and Java inventories then showed the exact Trino484 amd64 image ID `sha256:a2a3151903663b9ac0a8e4079984562a52e87a2dd7df3ec4085126a5946d9b49` is blocked by three HIGH/CRITICAL JAR findings: `org.apache.kafka:kafka-clients 4.3.1` has CRITICAL `CVE-2026-111108` and `CVE-2026-111115` (scanner lists fixes4.2.2/4.3.2), and `io.jsonwebtoken:jjwt-impl 0.13.0` has HIGH `CVE-2026-142242` with no scanner-listed fix. Current fresh scan `.build/m39/trino-scan.json` SHA-256 `7e47075d2557d5c0ece81c545d6d6914b3eca715539d2e474b423be44b291180`; unchanged SBOM SHA-256 `f81868b324b427696da0143b3ca8904f1512d1de5ae2058e5b74c5df2ee99ebb`. The unchanged SeaweedFS4.50 amd64 ID `sha256:6b131a5c6c7634c3dc0e0e92ed8412d54c5c84975209afdbb4ecb36003df46ec` has zero HIGH/CRITICAL in current fresh scan hash `3859c6c44a218bd10651ed3273f3f71e84322da067b34dea8d773a3b2252a6e9`; its existing SBOM hash is `05220587d8200679a0b90d6f4a3a342ede170e70a682830d64b94ead77858b4d`. Historical M3.8 zero-finding Trino scan used an expired DB and is not current evidence. No Trino container ran in M3.9, and no findings were suppressed.

The two independent harness invocations both fail closed at the image security gate, before Docker network/container creation. `.build/m39/run1.json` and `run2.json` record `BLOCKED_SECURITY_GATE` and verify no task-owned containers or networks remained. They are gate-block attempts, not successful reproductions; no Gold, Parquet, persistence, outage-recovery, CPU/RAM peak or runtime startup result is claimed for M3.9. The implemented Parquet verifier inspects Delta protocol/metadata/add/remove actions, active-file row counts, Parquet magic, physical and Arrow schemas/nullability, and exact signed int64 values; it remains unexecuted because executing the rejected Trino candidate is prohibited. M3.8 remains historical evidence for Trino-written Delta SQL/restart behavior only.

The retained-data verification ran a 128MiB one-shot file-copy helper and a 768MiB/1 CPU SeaweedFS container against a task-owned copy; the service was removed. Fresh-kernel notebook regressions all passed. `make check`:92 passed,7 opt-in skips,86.79% coverage; Ruff and `git diff --check` passed. Resource evidence: future harness caps Trino at3GiB/2 CPUs and SeaweedFS768MiB/1 CPU. No M3.9 Trino container started. Project checkout measured6.5GiB, Trivy cache3.4GiB (under its existing5GiB budget), and workspace free space about77GiB (above the25GiB stop threshold). PyArrow was installed only in the locked uv qualification group; no image or cloud resource was downloaded/provisioned. M3.9 therefore remains **PARTIAL**. M4 local development work may continue with Trino disabled and the blocker visible; no integrated Trino qualification, production deployment readiness, HA or distributed recovery claim follows.

**Independent file-format check on retained M3.8 data:** using a copy of the project-owned SeaweedFS store and the freshly zero-HIGH/CRITICAL SeaweedFS4.50 image (Trino was not started), PyArrow27 independently read the active Parquet files and Delta logs. Silver has commits0–1, protocol/metadata/add actions and5 rows; its Delta schema records `timestamp_ntz`, BIGINT amount (`long`), and nullable fields. Its physical Parquet schema is optional binary UTF-8 strings, optional INT64 timestamp with microsecond logical unit, and optional INT64 amount; Arrow reads `timestamp[us]` and `int64`, all fields nullable. Payments has commits0–2 with protocol/metadata/add/remove actions and2 active rows; its two active files each contain1 row and preserve `9007199254740993` exactly plus the committed value8. Active payment file SHA-256 values are `1c003f35d0740e1e35631b0a40fd33e4aeb1b5d0db058a44318da0cd2b0cca92` (value `9007199254740993`) and `19f2a9a0dc787d9dd873c5011a85c90de6ac6a560b5161cb2cc0082cbf0a27d1` (value8); the silver file is `aec81c9a18105c9f8299c178d1570c968ea4cf9f3faaf1f736b8438525391064`. M3.8's captured Trino SUM result `9007199254741001` equals the independently decoded payment values `9007199254740993 + 8`; the earlier all-four Gold SQL outputs remain the historical query evidence. This verifies retained M3.8 files, not a new M3.9 end-to-end run.

## M4.2 — Argo CD GitOps foundation

Argo CD **v3.6.7**, the latest stable release when checked on 2026-12-24, is selected from the official signed release (tag commit shown as `803c55c` on the release page). The [official v3.6 tested-Kubernetes table](https://argo-cd.readthedocs.io/en/stable/operator-manual/installation/#tested-versions) includes 1.35, matching the existing Terraform GKE Regular channel's Kubernetes 1.35 offline schema target; this is compatibility evidence, not a claim about the eventual GKE patch. The pinned [release](https://github.com/argoproj/argo-cd/releases/tag/v3.6.7) publishes `cli_checksums.txt`. Its locally verified file SHA-256 is `939e5cc69763cdbcc3c050ef06ba94c380a2c9ffa43f163ce866a03bc54a2fd9`; the manifest's published Linux amd64 CLI checksum is `ba0626c66c1edb9f2e0b19ed3bae641c9994c915abb586e3ff226a58bd19034b`. Reproduce with `curl -fLO https://github.com/argoproj/argo-cd/releases/download/v3.6.7/argocd-linux-amd64`, fetch the matching `cli_checksums.txt`, then `grep 'argocd-linux-amd64$' cli_checksums.txt | sha256sum -c`. The CLI binary was not downloaded or executed in M4.2.

`argocd/project.yaml` permits only `https://github.com/nhatminh06/liquiditygraph.git`, the in-cluster API destination and the pre-existing `liquiditygraph` namespace. Its namespaced allowlist is limited to Service, ServiceAccount, PersistentVolumeClaim, Deployment, StatefulSet, Job and NetworkPolicy; `clusterResourceWhitelist` and custom project roles are empty. The Application uses only `charts/liquiditygraph`, pins both its target and `liquiditygraph.io/approved-revision` to the immutable M3.9 base commit `ef7b69aef95935a43021a74339720fac04b3b96c`, and has no automated sync. `Prune=false`, `CreateNamespace=false` and `FailOnSharedResource=true` are explicit. No sync waves are needed while every workload is disabled. Promotion is a reviewed Git change that sets both revision fields to the approved 40-character commit, followed by a human-triggered sync. Rollback is a reviewed change to a previously approved SHA followed by manual sync; there is no automated rollback or prune path.

The Application's inline Helm values select profile `none`, set every component false, leave all three streaming image identities blank and leave workload identity annotations blank. It therefore asks Helm for no application workload. Kafka, Flink and Redis remain blocked until exact pullable registry digests are bound to their existing local qualification evidence. Inference, MinIO, Spark, Trino and all other blocked components remain off. Namespace `liquiditygraph` must be created by a separately authorized, namespace-scoped bootstrap step; Argo CD is not allowed to create cluster-scoped Namespace resources.

The private-repository annotation is an offline contract requiring an externally managed repository credential. The validator rejects its omission and tests ensure no Secret or credential value is committed. Argo CD repo-server's actual failure when that Secret is absent was **not** exercised because no controller or cluster was installed. The normal Argo installation's controller RBAC is also outside this change: AppProject limits this application's resources, but a future controller installation must have its service-account permissions reviewed and restricted before deployment. No GKE or cluster-admin role was created here.

Both full CRDs are preserved under `argocd/schemas/` from the immutable Argo CD `v3.6.7` source URLs: [Application CRD](https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/manifests/crds/application-crd.yaml), SHA-256 `9fd0da3e7097ad6d1af614fabd5c960bc7ddb00d768c3ef485a2fda6e9460df8`; [AppProject CRD](https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/manifests/crds/appproject-crd.yaml), SHA-256 `084150a2feccd188a1dee09cd8a3a259dfacecdfb7e10037df78900f60816482`. These hashes were calculated locally; upstream supplied no separate CRD checksum manifest. `make argocd-schema` verifies those hashes, extracts each `v1alpha1` OpenAPI schema, closes undeclared object properties except explicitly preserve-unknown nodes, and validates both resources. Eighteen focused tests cover valid schemas, bad types/unknown fields, duplicate YAML keys, repository, revision, path, destination, auth declaration, manual sync and disabled images/components. These are offline contracts, not actual controller reconciliation.

M4.2 consumed no containers, Kubernetes, GCP resources or Argo CD runtime. The two raw CRD files add 435,922 bytes. Existing M3.9 security blockers remain unchanged, and no integrated runtime/deployment readiness follows from this GitOps configuration.

## M4.3 — live Argo CD controller qualification preflight

**M4_3_BLOCKED before runtime setup.** At preflight, the host reported 15 GiB RAM total, about 3.1 GiB available, and 13 GiB of 15 GiB swap in use. The workspace had 77 GiB free; `/tmp` had 1.1 GiB free; the checkout measured 6.5 GiB. `kind`, Docker and kubectl binaries exist, but Docker API access to `/var/run/docker.sock` returned permission denied for `docker info`, container inventory, image inventory and `kind get clusters`. kubectl has no configured contexts. Podman, k3d and the Argo CD CLI are absent. Helm 4.3.0 is installed. Since existing Docker resources cannot be inspected and host memory/swap pressure is already high, creating a kind node plus an Argo CD controller is not safe. Official Argo CD v3.6 docs describe the non-HA install for evaluation/testing and provide no component CPU/memory resource requests or limits, so no upstream bound was available to justify using the remaining memory. No escalation, downloads, cluster startup, image pulls, Secrets or controller processes were attempted. No teardown was needed. M4.2 static qualification remains intact; all M4.3 controller, auth, effective RBAC, sync, drift, rollback and restart-recovery tests remain unrun. Retry only after an operator provides Docker access and confirms adequate available RAM, swap headroom and temporary storage, or a pre-existing isolated cluster with a verified resource budget.

### External workstation preparation

`scripts/m43_preflight.py` and `make m43-preflight` provide a read-only external-host gate. It checks Linux/architecture, effective CPU count, available RAM and swap headroom, checkout and filesystem capacity, `/tmp`, Docker or Podman daemon information and container-list access, kind, kubectl 1.35, Helm, and HTTPS reachability to the GitHub source and three image registries. It performs no runtime mutation or image transfer; therefore a passing result means **ready for a separate operator approval**, not that image pulls or cluster creation have been authorized or proven. Any missing permission, tool, network route, or capacity check exits nonzero. Latest laptop check remained BLOCKED: 2.77 GiB RAM available, 1.35 GiB of 15.34 GiB swap free, 1.03 GiB `/tmp` free, 76.26 GiB project-filesystem free, Docker 29.10.1 installed but daemon/info/list access denied, Podman absent, and all source/registry HEAD probes unavailable in this sandbox. The host reports 12 CPUs, kind 0.33.0, kubectl 1.35.8 and Helm 4.3.0. No container or image operation was attempted.

The conservative proposed disposable environment is one kind node on Kubernetes 1.35.0 with Argo CD v3.6.7 **core**, one replica per controller, no public service, and an 8 GiB container-memory cap. Proposed pod budgets are application controller 500m/1 GiB request and 1 CPU/2 GiB limit; repo-server 250m/512 MiB and 1 CPU/1536 MiB; Redis 100m/128 MiB and 500m/512 MiB; ApplicationSet controller 100m/128 MiB and 500m/512 MiB. Combined requests are 950m/1792 MiB and limits 3 CPU/4608 MiB. Reserve 2560 MiB of the node allowance for Kubernetes/system processes and retain about 1 GiB margin under the 8 GiB cap. These are planning values that must be applied to the disposable qualification manifests and observed; the upstream core manifest does not supply them. No existing M4.2 GitOps manifest is changed.

Before downloads, reserve at most 8 GiB for `kindest/node:v1.35.0`, 4 GiB for `quay.io/argoproj/argocd:v3.6.7`, 1 GiB for `public.ecr.aws/docker/library/redis:8.10.1-alpine`, and 2 GiB for runtime/log overhead: 15 GiB total. The Argo and Redis references come from the [Argo CD v3.6.7 core install manifest](https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/manifests/core-install.yaml); kind/provider behavior is described in the [kind documentation](https://kind.sigs.k8s.io/docs/user/quick-start/). These are conservative planning ceilings, **not measured OCI sizes**. The gate requires at least 45 GiB free on the container runtime filesystem before any later authorized pull, retaining 30 GiB free afterward; it also requires 30 GiB on the checkout filesystem and 5 GiB under `/tmp`. The operator must first resolve each image to the intended platform's immutable manifest digest and inspect compressed layer sizes, then keep the pull within these ceilings. Private GitHub repository authentication remains out-of-band: no credential is requested, inspected, generated, or stored by the script. A successful preflight does not authorize installation, image download, cluster startup, GitHub authentication, or deployment.

API TestClient investigation on the same sandbox: installed versions are Python3.14.10, FastAPI0.168.4, Starlette1.11.2, HTTPX0.29.0, AnyIO4.16.0, pytest9.2.0 and pytest-cov7.1.0; pytest-asyncio is absent. `pyproject.toml` has no asyncio mode, custom loop fixture or async pytest plugin. The hang occurs before any HTTPX request and reproduces with a minimal FastAPI app and a bare AnyIO blocking portal; direct asyncio lifespan startup/shutdown succeeds. A standard-library cross-thread asyncio wakeup also fails. The decisive sandbox check created a local `socket.socketpair()` but sending on it raised `PermissionError: [Errno 1] Operation not permitted`. This confirms a sandbox IPC restriction (case E), not an application lifespan problem. `TestClient.__enter__` cannot receive the portal startup signal, so its exit is never reached. Starlette emits a deprecation warning because its installed TestClient uses the plain HTTPX fallback instead of the newer `httpx2` package, but that fallback is not implicated in the pre-request portal hang; no dependency change was made. No production code, dependency versions, or test timeouts were changed. See [AnyIO's blocking portal docs](https://github.com/agronholm/anyio/blob/4.16.0/docs/threads.rst), [Starlette's TestClient docs](https://github.com/kludex/starlette/blob/main/docs/testclient.md), and the [TestClient implementation](https://github.com/kludex/starlette/blob/main/starlette/testclient.py) for the cross-thread portal behavior and HTTPX deprecation.

Other M4.3-R2 regression evidence: pytest collected 122 tests before the API case described above stalled; a 45-second guard ended `make check`. `make helm-schema` passed all 14 rendered resources across six renders and rejected both negative fixtures; `make argocd-schema`, Ruff lint and Ruff format checks passed. The 4 notebooks were not run because host memory, swap and `/tmp` fail the preflight safety thresholds even though the locked environment and 6.79 MB DVC dataset are present. OCI platform digests and actual layer sizes remain unavailable because registry probes fail; no download was attempted.

## M4.4.1 — direct Helm deployment audit (2026-12-25)

Scope is audit only. The current chart defaults to `profile: none`, empty images and no resources. Only `streaming` with explicit Kafka, Flink and/or Redis flags can render workloads; Flink requires Kafka, a ReadWriteMany checkpoint class and bounded simulation IDs. Other component flags fail render. The CI workflow tests and builds an inference candidate after the test/notebook gates, then scans it; it does not publish an image or deploy. `make check` includes unit/contract tests, while six or more service runtime tests are opt-in. Existing M3 Kafka/Flink/Redis local trials and M3.8 historical Delta/Trino work do not qualify this chart in Kubernetes. M4.1's offline chart validation covered 14 resources, not scheduling or recovery.

| Component | Chart image value and local qualified identity | Security and deployment state |
|---|---|---|
| Kafka 4.4.0 | Empty value; local ID `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` | M3.0 scan 0 HIGH/CRITICAL, SBOM 165 components; pullable manifest digest absent |
| Flink 1.20.5 | Empty value; local ID `sha256:793c51d71d4336c4e0ce2dc92e72692c4a36c966e548188da72187373d4334f5` | M3.1 final scan 0 HIGH/CRITICAL, SBOM 203 components; pullable manifest digest and verified local RWX storage absent |
| Redis 7.4.12 | Empty value; local ID `sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` | M3.2 OS scan 0 HIGH/CRITICAL with separate source-built Redis review and enriched SBOM; pullable manifest digest and external config Secret absent |
| Inference, materializer, Airflow, MLflow, MinIO, Spark, Trino | No chart workload or image value | Render blocked; inference Trixie 53 HIGH, Alpine 22 HIGH, Bookworm 42 HIGH/2 CRITICAL; MinIO source image 75 HIGH/7 CRITICAL; Spark candidates 154 HIGH/5 CRITICAL and 1012 HIGH/61 CRITICAL; latest Trino 1 HIGH/2 CRITICAL. Airflow qualified only natively. Do not activate. |

The ignored local scan/SBOM files for Kafka (`.build/m30-kafka-{scan,sbom}.json`), Flink (`.build/m31-final-{scan,sbom}.json`) and Redis (`.build/m32-redis-scan.json`, `.build/m32-redis-complete-sbom.json`) exist and their SHA-256 values match M3.0–M3.2. The latest Trino and SeaweedFS scan hashes match M3.9. These are historical exact-local-image findings, not fresh vulnerability database checks or registry attestations. Registry manifest digest, architecture, image configuration ID relationship, SBOM coverage and a current full security scan must all be checked for each eventual deployment artifact. No exact pullable image reference exists today.

The full streaming chart requests 4.625 GiB memory/950m CPU including the submission Job; container limits sum to 7 GiB memory/4 CPU, below the 8 GiB workload limit but leaving only 1 GiB for the kind node and other containers if that limit is interpreted as an aggregate host cap. Persistent claims total 11 GiB: Kafka 5 GiB RWO, Flink 5 GiB RWX, Redis 1 GiB RWO; `/tmp` emptyDir sizes are 128/128/128/128/64 MiB. The Kafka StatefulSet exposes internal port 9092 with a 9093 controller listener; Flink uses 6122–6124 and 8081, Redis 6379. Two policies select chart pods, deny other traffic and permit chart pod traffic plus DNS. Kafka uses PLAINTEXT within the namespace. Redis requires a pre-created Secret containing `redis.conf` with credentials; the chart does not provision it. There is no external ingress, NGINX auth, materializer, API endpoint, observability, HPA or cloud authentication test. Optional GKE service account annotations do not grant local authentication.

Kafka has TCP startup and readiness probes but no liveness probe. Flink JobManager/TaskManager have TCP startup probes only; the submission Job has no probe. Redis has TCP readiness and liveness probes but no startup probe. TCP success is weaker than application, checkpoint or authenticated readiness; no Kubernetes probe behavior has been qualified. The existing source tests cover Helm gates/selectors/resources/secrets, Argo policy/schema, application regression and opt-in service integration, but no actual kind Helm install, PVC binding, pod restart, network policy, Secret rotation, end-to-end inference or rollback test exists.

Current read-only host check: 77 GiB free on checkout filesystem, about 10 GiB available RAM; `.build` occupies 5.5 GiB. Docker API access is denied, so image/container inventory and aggregate container memory cannot be verified. Before any later runtime operation, confirm at least 30 GiB free on both checkout and Docker filesystems after estimated image/volume use, stop below 25 GiB, cap all project containers including kind overhead at 8 GiB and project local storage at 40 GiB, use one heavy profile, refresh complete security evidence and obtain separate operator approval. This audit creates no runtime resources. Direct Helm changes the requested deployment path, but M4 course requirements for Argo CD, manual promotion, monitoring, auth, HPA, tracing and logging remain unfulfilled until independently tested.

## M4.4.2 — minimum complete local deployment design (2026-12-25)

**Design status: offline proposal, not an approved or qualified deployment.** One disposable, single-node kind cluster and one direct Helm release in a dedicated namespace would run a bounded synthetic path: a setup/producer Job creates the two explicit Kafka topics and publishes a deterministic, recent synthetic trial; Kafka stores transactions; Flink consumes them from its existing earliest-offset setting, checkpoints, and publishes final feature snapshots; one materializer Deployment commits offsets only after Redis writes; Redis persists the latest vectors; one FastAPI Deployment serves both direct and institution inference from the verified immutable bundle. Stage the single release so the setup/producer Job completes before the Flink submission Job starts; never overlap their peak reservations. A port-forward for local acceptance is the only proposed client access. Use one simulation and the existing five-institution/1k-event fixture first; verify final watermark advancement, feature freshness and exact model/feature identity. The 300-second Redis feature age gate makes setup-to-inference elapsed time a hard acceptance check; regenerate a new bounded trial if it expires. No object store, registry server, batch engine, scheduler, public ingress, cloud service, Argo controller or observability stack is needed for this bounded path. This is synthetic educational inference, not production financial risk validity.

| Workload | Decision and exact M4.4.3 gap |
|---|---|
| Kafka | Reuse one chart StatefulSet, one RWO 5 GiB claim and internal broker service. Keep explicit topics, single partition and `auto.create.topics=false`; setup/producer Job must create topics before submission and publish from a bounded existing generator/publisher entry point. No such Kubernetes Job exists. |
| Flink | Reuse one JobManager, one TaskManager and one submission Job with stable source/operator IDs and `file:///state/checkpoints`. Replace the chart's unconditional RWX gate for the **single-node kind profile only** with an explicitly verified RWO class and one shared 5 GiB claim. Kubernetes documents RWO as one-node access that can include multiple pods on that node; PVC binding, ownership, concurrent mounts and checkpoint restart remain runtime gates. Multi-node/cloud mode retains the existing RWX or separately qualified object-store design. |
| Redis | Reuse authenticated single-node AOF StatefulSet, 1 GiB RWO claim and 256 MB `noeviction` ceiling. Require an operator-created config Secret with separate administrator, materializer and read-only inference ACLs; no credential goes in Helm values, logs or image. |
| Materializer | Add one replica and one dedicated service account using `online.materialize` and the qualified Kafka/Redis semantics. Its current CLI exits at 10,000 records or 60 seconds; a Deployment needs a bounded, restartable continuous loop with clean shutdown, explicit lag/error reporting and no offset commit on Redis/transport failure. This is missing application work, not a chart-only switch. |
| FastAPI | Existing `api.app_factory` can run **independently for direct `/v1/predict` and batch inference** from the verified bundle, without Kafka, Flink, Redis or live MLflow. The current Dockerfile is a rejected Trixie candidate (53 HIGH), so there is no deployable inference image. For `/v1/predict/institution`, add the locked Redis client to a newly qualified image, supply `LG_ONLINE_CONFIG`, retain the exact bundle identity, and qualify Redis-aware readiness separately: current `/readyz` checks the model only. Preserve the direct route as an isolated fallback qualification, not an online-data fallback. |
| Setup/producer | Add one bounded Job using the same application image as materializer/API, with deterministic seed, simulation ID, explicit recent UTC start and verified event count/provenance. It must create topics before Flink submission, publish with delivery acknowledgements, and advance event time enough to finalize a prediction snapshot. It is not a permanent producer service. |

**Minimum image inventory:** four distinct workload OCI manifests: the existing Kafka, Flink and Redis candidates plus **one newly built LiquidityGraph application image** shared by the API, materializer and setup/producer Job under separate service accounts and Secrets. The kind node image is a fifth, infrastructure image. The application image must contain only the exact locked runtime subset needed for bundle verification/inference, Redis, Kafka client and bounded generation; the present inference-only export does not include Redis or `confluent-kafka`, and its Trixie final image is security rejected. Sharing an image does not share credentials or Kubernetes permissions. Every workload and node image needs an architecture-specific immutable OCI manifest digest, verified configuration ID and provenance, complete SBOM, current full OS/language vulnerability scan with **zero HIGH/CRITICAL**, and a reproducible link from digest to scanned artifact. Kafka/Flink/Redis local configuration IDs and historical SBOMs from M4.4.1 are comparison evidence, not deployable digest references. None of the five required registry digests or the new application image is qualified now. No download/build/publication is authorized by this design.

**Provisional peak budget, one Job at a time:** Kafka 512 MiB request/1 GiB limit; Flink JobManager 768 MiB/1 GiB, TaskManager 1536 MiB/2 GiB; Redis 256 MiB/512 MiB; materializer 256 MiB/512 MiB; FastAPI 512 MiB/1 GiB; one submission or setup Job 256 MiB/512 MiB. Total pod requests are 4 GiB and peak limits 6.5 GiB; reserve 1.5 GiB within the hard 8 GiB kind-container cap for Kubernetes/system overhead. CPU requests: 250m Kafka, 250m JobManager, 500m TaskManager, 100m Redis, 100m materializer, 250m API and 100m active Job (1.55 CPU total). These are design targets, **not measured capacity**: Kafka/Flink limits are lower than the current chart, and runtime memory/eviction tests must pass before activation. Serialize the two Jobs. Claims reserve 11 GiB total; count image layers, volumes, logs, caches and data toward the 40 GiB project attribution limit. Check Docker's own filesystem, retain at least 30 GiB free after estimated use, and stop heavy work below 25 GiB. Existing unrelated containers remain untouched.

**Health, network and secret contract:** Kafka startup/readiness should verify a usable broker rather than only TCP; Flink startup/readiness must establish JobManager/TaskManager registration, while submitted-job/checkpoint state is a separate acceptance check; Redis readiness must authenticate with a least-privilege credential, while AOF recovery is a separate restart test; materializer startup/readiness must verify Kafka and Redis connectivity and report lag, with liveness tied to a running worker; API startup/readiness must verify bundle identity and, for institution serving, a read-only Redis round trip. Liveness must avoid restart loops during short dependency outages; Job completion and recorded outputs replace probes for finite Jobs. These probes are **to implement and qualify**, not present in the chart today. Preserve non-root, read-only root, dropped capabilities, seccomp and disabled service-account token mounts. Use internal services and namespace-scoped default deny; add only required DNS, chart-pod access to the Kafka broker, materializer/API access to Redis and local API port-forward paths. No public LoadBalancer/Ingress or anonymous Redis access. Kafka PLAINTEXT remains confined to this isolated local namespace; cloud/production transport authentication is a separate gate. Pre-create distinct Redis ACL config and client Secrets out of band. `online.from_config` rejects group/world-readable files, while Kubernetes Secret volumes default to root ownership; M4.4.3 must safely stage each client config as UID-owned mode 0600 in a bounded private ephemeral mount before starting the process, or provide an equivalently verified mechanism. Do not relax the private-file check or place credentials in command arguments.

**Remaining gates and ordered M4.4.3 work:** (1) Resolve candidate OCI manifest identities, provenance and externally verifiable current zero-HIGH/CRITICAL scan/SBOM evidence without pulling images; if complete evidence is unavailable, stop at the image gate. A new application image cannot be declared qualified from a Dockerfile alone. (2) Implement the bounded continuous materializer lifecycle and setup/producer entry point with unit and failure/replay tests; keep source contracts and synthetic provenance. (3) Extend the existing chart with API/materializer/setup workloads, private Secrets, local RWO checkpoint mode, meaningful probes and the reduced memory budget; retain fail-closed activation and default-empty values, add Helm/schema/negative security tests. (4) Run `make check` with >80% coverage, notebooks, Ruff, Helm and Argo schema gates on a host where TestClient IPC works; complete Docker/image/disk/memory preflight. (5) Obtain **separate operator approval** before any image pull, container build or kind creation; if image qualification requires local image execution, keep the deployment gate blocked until that approval and the subsequent exact-artifact scan pass. (6) Only after every required image passes the current security gate, run single-profile Helm install, end-to-end parity, restart/PVC/AOF/offset replay, probes, policies, resource measurements, failure recovery and Helm rollback; record actual evidence before changing deployment status. Spark, Trino, MinIO and Argo CD stay disabled. The broader M4 course gates for GitOps, auth, HPA, monitoring, tracing and logging remain open.

Design sources: existing chart and M3.0–M3.2 contracts above; [Kubernetes PV access modes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/) and [Secret file mode documentation](https://kubernetes.io/docs/tasks/inject-data-application/distribute-credentials-secure/) were checked through Context7. Context7 served current documentation without confirming an exact Kubernetes 1.35 revision; verify against the eventual kind version before implementation. No new dependency, manifest or production code was changed in M4.4.2.

### M4.4.4 local application image qualification (2026-12-25)

The application Dockerfile now uses a pinned linux/amd64 Wolfi base manifest `sha256:f3f22dd33a836ed631db7bfa616c386e4b39c4763120b24ced9179f1720e2505` in both stages, pins Python 3.14.11 and builder pip package versions, installs the exact SHA-256-locked `.build/requirements.txt` (`c69a02d77a98b2cce5fd4a2c431afef3d4fca972af63291f04a68519819a58a9`), and removes pip from the copied runtime virtual environment. The runtime stage has no build tool installation, uses UID/GID `10001:10001`, and sets `/app/venv/bin/python -m uvicorn liquiditygraph.api:app_factory --factory --host 0.0.0.0 --port 8000 --workers 1` as its entrypoint and arguments. The exact local OCI index is `sha256:3d8ec5a0639e6e6f1efc066da45600297e993817db12eb20c4fe9f09041b6303`; its linux/amd64 manifest is `sha256:63748ee026dd1cd1e662d06058825c9ee03fdfc001d17d36419850e17cbadb62`, config digest `sha256:a17d9b6acf45c91fac4ad39184822f6f2e35685724c6a29ed9ecd7ad917a388d`, source revision `ef578541fce402e627077f9116c207340ece8a24`, and uncompressed image size 520,290,106 bytes. This local identity is not a registry pull reference.

Trivy 0.77.0 scanned that exact local index with OS and Python vulnerability scanners and `--severity HIGH,CRITICAL --exit-code 1`: **0 HIGH, 0 CRITICAL**. The JSON result is `.build/m444/clean-scan.json` (SHA-256 `d3e5063a006e5e5bffc422b1b77a360cbf6de0b605815c24cc5033aaf3a4c4ba`); CycloneDX 1.7 `.build/m444/clean-sbom.json` contains 66 components (SHA-256 `0a8db8025989ac46355dee27ef55a256f5d4bdfc129e1fffa28bc46f848c7842`). `.build/m444/qualification.json` records the local image and evidence identities. The first Trixie candidate had 53 HIGH OS findings; the intermediate Wolfi candidate had one HIGH, `CVE-2025-47273` in setuptools 70.3.0 metadata bundled with pip. Removing pip from the runtime virtual environment eliminated that unused tooling; the final SBOM has no pip/setuptools Python component. No finding was suppressed or waived. Rolling transitive Wolfi packages still require renewed scanning for any rebuild.

An offline layer inspection of `docker image save` verified packaged `model.pkl` SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`, `metadata.json` `241b30901a723984fb5ccffcb530282acd3783d63b6f76b17c6d031f38a0cb02`, and `bundle.json` `239d3562d79ba502a6128a671ee373890b3d21a1c9d983f44ecf7b5e338bbd4e` against the verified staged bundle. No runtime container was started. The chart retains read-only root, dropped capabilities and bounded requests/limits: API 512Mi/1Gi, materializer 256Mi/512Mi, setup Job 256Mi/512Mi; the single-profile peak is 6.5Gi of pod limits within the 8Gi container cap. These are manifest limits, not measured usage. Host free disk after build was about 74GiB. Fresh `make check` passed 128 tests/7 opt-in skips at 84.71% coverage; `make helm-schema` validated 36 resources across seven renders and rejected both negative fixtures; `make argocd-schema`, Ruff and `git diff --check` passed. Container startup, image execution, pullable registry identity, Kubernetes resource use and full pipeline recovery remain untested, so M4.4.4 is **PARTIAL** and deployment remains blocked. No image push, runtime container, cluster or cloud resource was created.

### M4.4.4 runtime follow-up (2026-12-25)

Docker ran the exact local OCI index `sha256:3d8ec5a0639e6e6f1efc066da45600297e993817db12eb20c4fe9f09041b6303` and verified its linux/amd64 manifest `sha256:63748ee026dd1cd1e662d06058825c9ee03fdfc001d17d36419850e17cbadb62`. The one task-owned container used UID/GID 10001, the image's Python/Uvicorn entrypoint, a read-only root, dropped capabilities, no-new-privileges, bounded private `/tmp`, 1 GiB memory with swap disabled, one CPU, 128 PIDs, a 15-second stop timeout and a dynamically allocated loopback-only host port. Startup reached `/readyz` within the 60-second guard. `/healthz`, `/readyz`, `/v1/model`, `/v1/predict` (exact schema, synthetic provenance, probability `0.3200563753653829`) and `/metrics` returned HTTP 200; in-container `load_bundle` and model SHA-256 matched the approved identity under UID/GID 10001. Docker stop returned 0, container exit code was 0, no OOM was recorded, shutdown-complete logs were present, and only the task-owned container was removed. No dependency service or Kubernetes recovery was exercised. The local runtime result is `.build/m445/runtime.json` (SHA-256 `59b3d217c1c1796958c7c3cd964bc295222ff27d56adee7ad2343a8748811126`) and startup/shutdown log `.build/m445/startup.log` (SHA-256 `98e8c74368d23c3c61784989a3d71e1c31006882c990bc1406567ad24ad8690e`); these are ignored local evidence files. A refreshed fail-closed Trivy 0.77.0 scan of the same index found **0 HIGH, 0 CRITICAL**; `.build/m445/runtime-image-scan.json` SHA-256 is `95c4872a8d97c8fa37919be3e24431a22bb82045f4d79b8406a2a410766f878d`. The M4.4.4 CycloneDX SBOM and its recorded hash remain unchanged.

The release workflow intentionally does not publish. Local Docker registry authentication is absent, and no destination repository/tag has been approved. Stop before any push or cluster creation; after separate authorization, verify destination ownership/authentication, absence of an existing release tag, the registry's immutable manifest digest, a clean-environment pull of that exact digest, and repeat identity/security/runtime checks before Kubernetes scheduling, probes, service connectivity, restart/rescheduling and bounded recovery. Argo CD reconciliation follows those gates. Current status is **local inference runtime PASS; deployment PARTIAL**. No public service, cloud resource, registry publication, Kubernetes resource or Argo CD reconciliation was created.

### M4.5 controlled adoption security gate (2026-12-25)

The explicitly authorized commit `a8c249d303f5e4862d68d94e60be5a448d1455f4` was pushed to and verified on `origin/feature/m4.3-argocd-controller`; the Application retains chart revision `a14c3dc7046fcfd0156dd175450820cd647910da`. Upstream stable Argo CD v3.6.7 index `sha256:a7a33ec4006a976e962585ba7333777e5c065ba92e7860b4d5f8a91f6e826910`, amd64 manifest `sha256:8072bb32c65a4a95321c0fbb987924acdfe5ac7b5c4f00895e7ab7bd200e00f2`, failed Trivy0.77.0 with34 HIGH/1 CRITICAL findings. Critical CVE-2026-37236 affects embedded grpc-gateway1.16.0, with no fixed version listed; HIGH findings include Ubuntu passwd/login.defs, Go stdlib and dependencies in argocd/git-lfs/helm/kustomize/pebble. No scanner suppression or exception was used. Exact scan `.build/m45/argocd-scan.json` SHA-256 `1fcb135ce72b37a5cf10b5a084ac6952e246e944a6a7b100b806ab3310a0d394`, CycloneDX `.build/m45/argocd-sbom.json` SHA-256 `4de0a2e6d16f6c01bb8920fa10da5a9b28cfeed57365dec0d96db62aee5bb7c4` preserve rejection evidence.

Installation stopped before any cluster mutation or credential creation. Helm revision10 and all Pod/PVC UIDs match the preflight snapshot; no adoption, synchronization, drift, rollback or controller restart occurred. A zero-HIGH/CRITICAL Argo image and qualified installer dependencies remain prerequisites. Context7 confirmed namespace-install lacks CRDs and requires explicitly scoped destination credentials/RBAC for same-cluster reconciliation; no cluster-admin installation was attempted. Current kind memory use was about3GiB within the existing8GiB cap, with70GiB host disk free. This is **M4_5_BLOCKED**, not controller qualification.

M4.5 temporary development exception (owner authorized 2026-12-25): permit only `quay.io/argoproj/argocd@sha256:8072bb32c65a4a95321c0fbb987924acdfe5ac7b5c4f00895e7ab7bd200e00f2` for isolated `kind-liquiditygraph` qualification. The recorded34 HIGH/1 CRITICAL findings, including CVE-2026-37236, remain accepted development risk, not remediated or production-qualified. No suppression or scan-policy change. Scope is bounded core controllers in `argocd`, private ClusterIP API, namespace-restricted destination permissions without delete or application Secret access, no automated prune/self-heal, exact Git/image identities and stop-before-replacement adoption checks. Exception requires removal/review before any broader deployment; it is not authorization for production. `scripts/argocd_development.py` checks upstream manifest hash, pins exception image and independently qualified Redis, caps aggregate core workload memory at1408Mi, and restricts network paths to namespace services, DNS, API and GitHub-published Git-service IPv4 CIDRs. The single resolved-IP policy initially failed on DNS rotation; official `/meta` Git-service ranges now handle that rotation, but require review if GitHub changes its published ranges.

Development adoption migration check: private repository connection reported Successful; all22 desired manifests server-dry-run without any Pod-template or PVC-spec changes. Controlled sync may add Argo tracking/last-applied metadata only; it must not replace Pods/PVCs, prune or change images. Preserve the Helm revision10 record, disallow parallel Helm mutations during qualification, and stop if UID/spec comparison changes unexpectedly. Existing kindnet alone did not establish policy enforcement, so an explicit acceptance check was run: API-server Pod resolved the inference Service but a direct-IP TCP connection timed out, while the materializer reached that same Service IP with HTTP200. This verifies the tested isolation path, not every possible network route. Destination configuration now uses empty credentials with upstream v3.6.7 `rest.InClusterConfig()` support, retaining namespace restrictions and rotating projected service-account tokens. The bootstrap one-hour bearer token and its last-applied metadata were removed; API-server destination access has a separate read-only Role.

M4.5 development qualification result: all four core components Ready; private repository authentication passed three consecutive forced checks after replacing transient DNS-IP egress rules with GitHub-published Git-service CIDRs. Application is Synced/Healthy at `a14c3dc7046fcfd0156dd175450820cd647910da`. Manual initial adoption and drift restoration succeeded without changing any application Pod/PVC UID or Helm revision10. Drift test changed only a Service metadata label, observed OutOfSync with self-heal disabled, then restored it via manual sync. Actual Argo history rollback from published `a8c249d303f5e4862d68d94e60be5a448d1455f4` to a14c3dc passed; these revisions have identical chart content, so this verifies revision selection/history rather than a workload-version migration. Application-controller restart recovered Synced/Healthy. Readiness and direct approved-model inference HTTP200/probability0.3200563753653829 passed after adoption, drift, restore, newer revision, rollback and restart. Kafka retained transaction offsets0..2002 and feature offsets0..5; Redis authenticated successfully. R4 online snapshots had a finite TTL that elapsed before this session; fresh online-feature recovery was not retested here.

Installed scope: namespace `argocd`, two required CRDs, three Deployments and one controller StatefulSet, six ClusterIP Services, four explicit service accounts, two local Roles/RoleBindings, six explicit ConfigMaps, six credential/config Secrets (including controller-generated bootstrap admin Secret), two NetworkPolicies, existing AppProject/Application, and two narrowly scoped destination Roles/RoleBindings. No ClusterRole/ClusterRoleBinding was installed. Upstream Redis Secret-management Role/Binding were removed as unused. Application changes were tracking/last-applied metadata plus the deliberately restored Service label; all application resource UIDs and data claims remain preserved. Helm release metadata remains revision10; avoid competing Helm writes after adoption.

Evidence `.build/m45/` includes replacement-check, adoption, drift-detected/restored, new-revision, rollback, controller-recovery, final-application, repository-verified and health snapshots. Refreshed Trivy scan deliberately retained failing exit code1 with34 HIGH/1 CRITICAL; `development-current-scan.json` SHA-256 `49a837a1eae68c2e75f891118050b49bc346fa4a000e870e568e30212e0f092f`. Production security gate remains failed. Full137 tests passed/7 opt-in skips,84.78% coverage; Helm lint/schema, Argo schema, Ruff and whitespace passed. Development functional status is PASS under the explicit exception; security risk remains temporary and must be reviewed/retired before broader deployment. Network checks cover the tested paths; GitHub range changes and credential expiry/revocation can require maintenance.

### M4.6 lifecycle and recovery qualification (2026-12-25)

Work is isolated on `feature/m4.6-lifecycle` from a563a1d; original feature and milestone branch tips are preserved. Distinguishable local chart revisions are A `5ebf3a0adecbcce7d5e1013a9a634560afe0a84e` (online inference enabled) and B `afb7b60e6707161be4fa718a825e40a898908525` (disabled). The only behavior switch is the existing application's `LG_ONLINE_CONFIG`: A permits online institution inference, B returns503 while direct model inference remains available. Render/schema tests pass for both; final working defaults restore A. Neither revision was published or deployed because Git pushing is prohibited. Meaningful Git-driven A→B→A is therefore **BLOCKED**, not inferred from local renders or M4.5's identical-chart rollback.

`scripts/m46_acceptance.py --execute --output .build/m46/UNIQUE_RUN` performs bounded Kafka checksums/offsets, fresh controlled online fixtures, AOF recovery, corruption rejection/repair, Service-label drift/manual GitOps restoration, controller restart and protected-identity checks. It archives AOF bytes before intervention and refuses output overwrite, insufficient disk reserve, unreviewed Redis default-user configuration, record/byte budgets, unapproved revision behavior and unexpected persistent-resource replacement. Optional `--revision-a/--revision-b` requires remotely fetchable immutable, distinguishable revisions and allows only the online-inference configuration delta; this functional stage remains unqualified until publication is separately authorized. Explicit inference rollouts are allowed only for that stage; otherwise only planned Redis/Kafka and Argo controller Pods restart.

A real initial failure was preserved: Redis7.4.12 AOF replay rejected Lua-propagated MULTI/EXEC operations under the disabled default user's empty ACL, so a fresh fixture was missing after restart. ACL LOG identified internal SELECT denial. The external config Secret now retains `user default off`, the same named users/credentials, and only grants the disabled internal replay identity `HSET`, `PEXPIREAT`, `SET`, `SELECT` on `~lg:online:v1:*`. No anonymous/default authentication was enabled; both are explicitly rejected before/after recovery. The narrowly scoped transformation is versioned and tested, but no Secret content is committed. Existing AOF files were backed up, never truncated, rewritten or deleted by the harness. Successful restart logs contain AOF loading and no replay-client errors. This is AOF reconstruction of fresh controlled synthetic feature hashes, not recovery of expired historical snapshots or a destructive AOF repair test.

Two complete repetitions passed recovery/reconciliation in38.531s/38.564s. Redis restart1.956s/2.008s; Kafka12.992s/12.984s. Per-run raw snapshot SHA-256 and feature vector/identity/prediction survived byte-for-byte; TTL decreased899996→880610ms and899997→880683ms rather than resetting. A separately corrupted task fixture returned HTTP422 after recovery (0.0103s/0.0106s bounded check), then recovered to HTTP200 after restoring its known canonical digest. Good-fixture inference remained HTTP200/probability1.0. Fixtures are copied from durable synthetic feature templates, assigned new unique test institution IDs and current timestamps, and expire naturally; they are not presented as recovered historical observations.

Kafka remains2002 inputs and5 feature records, with framed offset/key/value SHA-256 `7bba70bb74ccd6146a25749c6ae70aad50cd1f99858097680bd50660a1d491e0` / `91e82a9983c4f0e2ae42f4a251d9b16787f5108e9a3d08c5269d2f54e3188a80` unchanged in both runs. Flink/materializer committed offsets remain2002/5 with lag0; a unique test consumer resumed exactly at its committed offset37. No duplicate processing or loss was observed in these bounded checks; no exactly-once claim follows. All three PVC UIDs, Application UID7658dd13-726e-4401-9cf9-edef3081e991 and all non-target application Pod UIDs are unchanged; only explicitly restarted Kafka/Redis Pods have new UIDs. Flink job remains RUNNING; Argo remains Synced/Healthy at published a14c3dc. `.build/m46/summary.json` records exact identities/measurements; reproduction report SHA-256 values are309908684183df36df08a099353cd4c2abacbd28f9b6965a63c7b91e8450e71c and354514dc9a2a2adbb09bf25e220c991d4f68027550766c5e442f3a6288a455fd. Overall M4.6 is PARTIAL pending meaningful published-revision rollback. The Argo development exception remains34 HIGH/1 CRITICAL with no suppression or production qualification.

Actual engineering usage: Ponytail retained the qualified images and existing FeatureStore/Kafka contracts instead of adding services; Superpowers systematic debugging preserved the failing AOF evidence and traced ACL LOG to the internal SELECT permission before two successful repetitions; Context7 Redis documentation informed AOF/TTL handling (current docs did not certify exact7.4 coverage); the existing Graphify graph located FeatureStore.put/get and materialize dependencies without committing generated artifacts. Trail of Bits was unavailable. Full146 tests passed/7 skipped,84.78% coverage; Helm lint/schema, Argo schema, Ruff and whitespace passed. The harness reports PARTIAL and exits2 when functional Git rollback is blocked; its recovery sub-result can independently be PASS.

### M4.6 controlled functional rollback completion (2026-12-25)

After explicit publication authorization placed ebbcbcd and its A/B ancestors on the remote M4.6 branch, the owner separately authorized the behavior-changing A→B→A test. Two complete harness executions now PASS: `.build/m46/functional-cycle1/result.json` SHA-256 `b872bb0240ae5dc8abfc325a650d41b26adce1920ed04d45c9676babd1437989` and `functional-cycle2/result.json` SHA-256 `e07c0c336b6635eb5934ba8f4b35ac52e6c4fb2bd02ad3e21c70052459d5cad3`. Both promoted A5ebf3a0→Bafb7b60→A5ebf3a0 through Argo's immutable Git source revision, observed actual institution-inference HTTP200→503 (`features_unavailable`)→200, and recovered the exact original fixture feature ID/probability1.0. Retained ReplicaSets prove LG_ONLINE_CONFIG absent in B and present in A with unchanged application image cbeb3ee8… and approved model SHA6645ded2…. These are distinguishable configuration revisions, not identical-chart rollback evidence. Final Application manifest and live state pin A `5ebf3a0adecbcce7d5e1013a9a634560afe0a84e`.

Complete runs took62.716s/58.525s. Redis AOF recovery1.977s/2.178s and Kafka restart12.983s/11.994s passed with fresh controlled fixtures, preserved checksums/TTLs, corruption rejection/repair and offset37 continuity. Kafka2002 input/5 feature records and original processor offsets2002/5 remained unchanged. Drift detection/manual restoration and application-controller restart passed in both runs. All three persistent claim UIDs and Application UID7658dd13-726e-4401-9cf9-edef3081e991 remain unchanged, with Helm revision10 preserved. Only explicitly planned Kafka/Redis restarts and inference configuration rollouts replaced application Pods; all non-target Pod identities survived. Final Flink job RUNNING, Argo Synced/Healthy, online inference restored. `.build/m46/functional-summary.json` contains exact identities/metrics; `functional-replicasets.json` preserves the effective configuration evidence.

M4.6 functional/data-recovery status is now **M4.6_PASS for isolated development**. Full146 tests passed/7 opt-in skips,84.78% coverage; Helm lint/schema, Argo schema, Ruff and whitespace passed. This closes the earlier publication/meaningful-rollback blocker. No further Git push, production action, image rebuild/publication or cloud change occurred. Argo's34 HIGH/1 CRITICAL temporary development exception remains; multi-node disaster recovery and exactly-once semantics are not established by these bounded tests.

## M4.7-R2 simulation configuration contract (2026-12-25)

The deployment has one explicit `app.simulation` value matching `[A-Za-z0-9_-]{1,128}`. Helm passes that value to the deterministic producer, the Flink source allowlist, Redis secret staging/materializer and online inference. Both Redis-backed workload paths reject a Secret whose `simulation_id` differs before starting; API startup independently checks the expected ID. Redis keys remain namespaced by simulation, snapshot writes reject another ID, and unknown feature events are counted invalid rather than materialized into another namespace. Existing `r4trial` data and approved Argo configuration remain compatible; it is no longer a runtime default. `flink.simulations` is rejected as a legacy independent override. This source contract is locally tested only: no workload was deployed and no events were generated. The application image must be rebuilt and security-qualified before deploying these source changes; no runtime qualification is implied.

## OCI-M0 planning decision (2026-12-25)

OCI is the proposed 30-day development environment for the three course modules. The separate `infra/oci` module selects an existing compartment, `VM.Standard.E5.Flex` at up to4 OCPUs/32 GB, Ubuntu24.04, 100 GB boot and up to150 GB data, one private Object Storage bucket, one VCN/subnet, SSH ingress from one approved `/32`, and a USD225 monthly budget with actual-spend alerts. No public K3s, Kafka, Redis, database or MLflow ingress is configured. OCI CLI credentials, subscribed region, quotas, trial end date and remaining credits are unavailable locally; no real plan or apply has occurred. The older GCP Terraform is retained unchanged.

Oracle's published USD E5 rates are $0.0300/OCPU-hour and $0.0020/GB-hour; block capacity is $0.0255/GB-month and boot performance at10 VPUs is $0.0017/VPU-GB-month ([Oracle price list](https://www.oracle.com/asean/a/ocom/docs/corporate/pricing/oracle-paas-and-iaas-global-price-list.pdf)). At4 OCPUs/32 GB the compute estimate is $0.184/hour, $4.416/24 hours, or $132.48/720 hours. Provisioned 250 GB of volumes adds $6.375/month plus $1.70/month boot performance, for **$140.555 per 30 days**, excluding Object Storage beyond the first10 GB, requests, data transfer and applicable taxes. The 30-day figure assumes nonstop compute and no other OCI resources; actual trial balance and expiration must be checked before apply ([Oracle billing view](https://docs.oracle.com/en-us/iaas/Content/GSG/Concepts/console_topic-AccountCenter-Billing.htm)). The $225 budget sends alerts and does not enforce a hard spending stop. A stopped instance still leaves provisioned storage charges. K3s uses boot-volume local storage initially; the attached data volume is prepared separately for datasets, without automatically formatting an unknown device.

Local OCI-M0 validation: Terraform1.15.9 formatted and validated pinned OCI provider10.1.0;3 mocked tests passed, including public SSH and oversize-compute rejection. Trivy cached-policy scan returned0 HIGH/CRITICAL findings. Full make check passed161 tests/7 existing opt-in skips at85.57% coverage; Helm schema validated33 resources, and Ruff/whitespace passed. OCI CLI and `~/.oci/config` are absent, so subscribed region, shape availability, service limits, existing resource charges, trial remaining balance and expiration cannot be asserted. No real Terraform plan was generated. Ponytail kept a separate minimal OCI module; Superpowers debugging and verification guided mock guards and provider schema correction; Context7 provided OCI resource and K3s install semantics. Direct Terraform inspection was sufficient, so Graphify was not run; Trail of Bits and Diagram Design were unavailable. The GCP module and local cluster were not modified.
