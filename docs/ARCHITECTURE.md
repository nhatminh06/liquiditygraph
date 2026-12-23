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
