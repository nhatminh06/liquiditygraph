# LiquidityGraph

LiquidityGraph is an educational financial risk intelligence and MLOps platform. It demonstrates how event streams, bounded batch analytics, model workflows, private inference, and GitOps delivery can work together under constrained compute and storage budgets.

Public financial observations, deterministic synthetic transactions, and simulated exposure relationships keep separate provenance. Model outputs demonstrate software behavior; they are not validated production risk signals.

## Key features

- Kafka and Flink event processing with Redis-backed online features and FastAPI inference.
- Airflow-orchestrated Spark and Delta batch processing, queried with Trino.
- DVC dataset lineage, Hera-authored training workflows, private MLflow registry, and OCI Object Storage artifact proxying.
- Private OKE serving with KServe, immutable OCIR images, guarded GitHub Actions release builds, and manually synchronized Argo CD.
- Prometheus, Grafana, Loki, and Tempo instrumentation.
- Private MinIO S3 storage with scoped credentials and restart-persistent objects; bounded Spark/S3A → Delta → Trino integration passed.

## Architecture

```mermaid
flowchart LR
  DVC[DVC dataset] --> Hera
  OCI[OCI Object Storage]
  Bundle[Checksum-verified release bundle] --> Actions[Guarded build + scan + SBOM + parity]
  Actions --> OCIR[Private immutable image digest]
  subgraph OKE[Private OKE]
    Sources[Public observations + synthetic transactions + simulated exposures]
    Sources --> Kafka[Kafka] --> Flink[Flink windows] --> Redis[Redis features] --> Inference[Private inference service]
    Sources --> Stage[Bounded object staging] --> Airflow[Airflow] --> Spark[Spark + Delta] --> Trino[Trino SQL]
    Hera[Hera training workflow] --> MLflow[Private MLflow registry]
    MLflow -->|S3-compatible API| OCI
    MLflow --> Bundle
    OCIR --> Argo[Manual Argo CD sync] --> Inference
    MinIO[MinIO + persistent bucket]
  end
  MinIO -->|S3A: bounded integration verified| Spark
```

The system runs bounded profiles rather than every workload at once. The stored 100 GiB dataset has not been processed in full. A 10,000-record Airflow → Spark/S3A → MinIO Delta → Trino trial passed. Full-dataset processing remains deferred pending exact image security identity reconciliation and capacity measurement.

## Technology stack

| Area | Tools |
|---|---|
| Application and data | Python 3.14, FastAPI, scikit-learn, Kafka, Flink, Redis |
| Batch and workflows | Airflow 3.4, Spark 4.1, Delta Lake 4.3, Trino 484, DVC, Hera, MLflow |
| Delivery and cloud | OCI Object Storage, OKE, OCIR, GitHub Actions, Argo CD, Helm |
| Observability | Prometheus, Grafana, Loki, Tempo |
| Testing and supply chain | pytest, Ruff, Trivy, CycloneDX SBOM |

## Verified engineering results

- v1.0.1 release workflow [run 52156785356](https://github.com/nhatminh06/liquiditygraph/actions/runs/52156785356) built and published an immutable inference image. Trivy reported 0 vulnerability rows; its CycloneDX SBOM contains 87 components; five reference prediction vectors passed parity.
- OKE runs the approved image digest `sha256:2a129583be84a34e5dd0315ccdd1823a8cb8d745f7c4a869b0de045789b96978`; Argo CD is Synced/Healthy and inference is Ready.
- A bounded Spark/Delta/Trino qualification matched an independent reference for 1,091,693 records. A separate OKE pilot verified 10,000 records. Neither represents full-dataset processing.
- The private Object Storage dataset inventory is 800 objects, 107,374,182,613 bytes, and 436,677,643 generated records. Inventory and sample readback passed.
- MinIO object checks and Airflow → Spark/S3A → Delta → Trino passed: 10,000 unique records and 503,736 cents matched an independent query.
- Native regression: 250 tests passed, 7 skipped, 86.24% Python coverage. Focused Module II tests passed 5/5; sandbox socket restrictions require native execution for API tests.

## Quick start

Requirements: Python 3.14 and `uv`.

```bash
uv sync --locked
make check
```

The repository includes deterministic synthetic data, model lifecycle code, notebooks, and offline deployment contracts. Runtime services and cloud credentials are not included in a checkout. Use the project’s locked dependencies and existing test targets; avoid starting multiple infrastructure profiles on a resource-limited host.

## Cloud deployment and demo

Cloud access is private and requires owner-provided OCI and Kubernetes credentials. The deployed inference image is already promoted. After an approved GitOps change, an authorized operator reviews the exact revision, then manually syncs and waits for health. Do not apply a local chart or Terraform plan as a substitute for that promotion path.

For an authorized operator session, point `KUBECONFIG` at the approved private OKE configuration and inspect status:

```bash
export KUBECONFIG=/path/to/owner-approved/oke.kubeconfig
kubectl get nodes
kubectl -n argocd get applications
argocd app get liquiditygraph-inference
```

For an explicitly authorized promotion of a reviewed revision, use `argocd app sync liquiditygraph-inference` followed by `argocd app wait liquiditygraph-inference --sync --health`.

The live dashboard and inference endpoints are private; no public demo URL or screenshot is available. Course status and operational evidence are in [ROADMAP.md](docs/ROADMAP.md) and [ARCHITECTURE.md](docs/ARCHITECTURE.md). Keep credentials and private endpoint details out of screenshots and Git.

## Project structure

```text
liquiditygraph/       Application, model, API, streaming, and batch code
streaming/            JVM streaming job
orchestration/        Airflow DAGs and locked environment
notebooks/            EDA, preprocessing, modeling, and deployment notebooks
charts/               Helm application chart
infra/                OCI, OKE, and Terraform configuration
artifacts/            Qualified model and reproducibility artifacts
scripts/              Validation, deployment, and acceptance helpers
tests/                Unit, contract, and focused integration tests
docs/                 Architecture decisions and course roadmap
```

## Limitations and license

This is an educational platform, not a production financial risk service. Synthetic labels and predictions do not establish real-world model validity. Full Kubeflow Pipelines and GCP-specific requirements remain unresolved. The complete 100 GiB dataset has not been processed; Trino catalog durability and some course requirements remain partial or deferred. Spark image security qualification is unresolved: scanned config `ce04adef…` differs from recorded `8b0f1f91…`, and High findings were recorded as 65 versus 68. No qualified Spark image is distributed with this release. Development-only vulnerability exceptions and private infrastructure require operator review before any broader use.

Original LiquidityGraph project code is licensed under the MIT License. Third-party components retain their respective licenses; MinIO is distributed under AGPL-3.0-or-later. Review third-party notices and obligations before redistribution.

Third-party licensing: MinIO runs as an unmodified, separately fetched service; this repository does not contain or redistribute its binary or source. Its pinned image is not covered by MIT. If distributing MinIO binaries or modified versions, retain upstream notices and provide the corresponding source required by AGPL; modified network deployments must also offer corresponding source to users. See [upstream license](https://github.com/minio/minio/blob/master/LICENSE). Other dependencies retain their own licenses; preserve their installed LICENSE/NOTICE files when distributing container images.
