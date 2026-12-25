# LiquidityGraph

LiquidityGraph is an educational financial risk intelligence and MLOps platform. It connects deterministic synthetic transaction generation and settlement, point-in-time features, model experiments, streaming materialization, online inference and manually promoted GitOps deployment. Public observations, synthetic transactions and simulated exposures remain distinct. The project makes no production financial validity claim and does not treat simulations or unverified labels as authentic interbank data or ground truth.

- [Roadmap and course requirements](docs/ROADMAP.md)
- [Architecture, qualification evidence and limits](docs/ARCHITECTURE.md)

## ML pipeline and model lifecycle

The Python package provides dataset generation, validation, feature and label construction, training/evaluation, DVC dataset identity, MLflow experiment tracking and explicit model promotion/retrieval. Four bounded notebooks exercise EDA, preprocessing, modeling and deployment preparation. The deployed API loads a checksum-verified, approved model bundle; direct-feature inference and online institution inference use the same model identity. Synthetic metrics demonstrate software behavior only.

## Local Kubernetes deployment

The existing Helm release runs in the private `liquiditygraph` namespace on the dedicated single-node `kind-liquiditygraph` development cluster. The streaming path is:

```text
synthetic producer -> Kafka -> Flink -> Kafka feature topic -> Redis materializer -> FastAPI inference
```

The bounded M4.4.8-R4 run published 1,000 deterministic transactions and a watermark. Flink emitted five feature events; Redis materialized five snapshots, each matching the independent feature oracle. Institution inference returned HTTP 200 with probability `1.0`. Materializer and inference restarts preserved feature identity and values. Spark, Trino, MinIO, Airflow and MLflow workloads remain disabled in this deployment.

Published streaming and inference images are pinned by OCI index digest:

| Component | Immutable image reference |
| --- | --- |
| Kafka | `ghcr.io/nhatminh06/liquiditygraph-kafka@sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` |
| Flink | `ghcr.io/nhatminh06/liquiditygraph-flink@sha256:5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68` |
| Redis | `ghcr.io/nhatminh06/liquiditygraph-redis@sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` |
| Inference | `ghcr.io/nhatminh06/liquiditygraph-inference@sha256:cbeb3ee8e1afc5ac4dee9515403f2f9216284240bc158b7eeae16b5a3549bb1e` |

The recorded Trivy 0.77.0 scans for these four exact image identities reported zero HIGH and zero CRITICAL findings; CycloneDX SBOMs and platform identities are documented in the architecture record. Any rebuilt image requires a new scan and qualification.

## Argo CD and M4.6 evidence

Argo CD manually reconciles the Helm chart from a pinned Git revision. Automated pruning and self-healing are disabled. Two complete M4.6 acceptance runs exercised meaningful GitOps A→B→A configuration changes: institution inference returned HTTP 200→503→200, with the original feature identity and probability restored. Each run also verified Redis AOF recovery, Kafka restart and consumer-offset continuity, drift detection/restoration, controller recovery and persistent-claim identity preservation. Kafka retained 2,002 input records and five feature records; committed processor offsets were 2,002/5 with zero observed lag. The bounded checks do not prove exactly-once processing.

Argo CD v3.6.7 is covered by an explicitly authorized **development-only security exception**: its exact image scan reported **34 HIGH and 1 CRITICAL** (CVE-2026-37236). No findings were suppressed, and this image is not production-qualified. Multi-node disaster recovery, production authentication, cloud deployment and production financial validity remain unqualified.

## Development and verification

Use Python 3.14 and uv. Run `make setup`, then `make check` for tests, Ruff lint/format and the coverage gate. Run `make notebooks` to execute the four notebooks in fresh kernels. `make helm-schema` and `make argocd-schema` validate deployment manifests. Hosted CI tests and scans a local candidate image; it does not publish images or deploy infrastructure.

Synthetic records use integer USD cents and deterministic seeds. Generated datasets, model artifacts, credentials and local DVC remotes are not committed. Terraform is validated offline; no GCP resources or billing have been activated. See the roadmap and architecture for milestone-specific acceptance evidence and remaining qualification gaps.
