<div align="center">

<img src="docs/screenshots/liquiditygraph-mark.svg" width="72" alt="LiquidityGraph geometric network mark">

# LiquidityGraph

**Distributed financial risk intelligence.**<br>
Explore transaction flows and predict synthetic institutions’ liquidity stress over the next 15 minutes.

[![CI](https://github.com/nhatminh06/liquiditygraph/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nhatminh06/liquiditygraph/actions/workflows/ci.yml)
[![MIT](https://img.shields.io/badge/license-MIT-9fe4c2)](LICENSE)
[![Release](https://img.shields.io/github/v/release/nhatminh06/liquiditygraph?color=9fe4c2)](https://github.com/nhatminh06/liquiditygraph/releases)
![Python · Kubernetes](https://img.shields.io/badge/Python_%C2%B7_Kubernetes-OCI-203440)

[Overview](#overview) · [Results](#key-results) · [Architecture](#architecture) · [Features](#features) · [Quick start](#quick-start)

</div>

<img src="docs/screenshots/dashboard-overview.png" width="100%" alt="LiquidityGraph Network Overview showing historical synthetic transaction activity and institution aggregates">

<p align="center"><sub>Actual private OKE dashboard · Synthetic educational data</sub></p>

<!-- Replace this note with the owner-recorded video link when available. -->
<p align="center"><em>Product demonstration video coming soon.</em></p>

## Overview

Financial institutions need enough available liquidity to settle payments as they arrive. Payment delays, concentrated counterparties and uneven outgoing flows can increase settlement pressure.

LiquidityGraph makes that problem explorable through synthetic transactions, institution-level analytics and a 15-minute stress classifier. Its financial workstation connects bounded historical queries with online predictions, while the underlying platform demonstrates streaming, durable batch processing, reproducible model delivery and private cloud operations.

Public financial observations, synthetic transactions and simulated relationships retain distinct provenance. The predictions demonstrate an educational model, with no claim of real-world financial validity.

## Key results

| Verified achievement | Scope |
|---|---|
| **100 GiB stored** | 800 OCI Object Storage objects totaling 107,374,182,613 bytes, approximately 107.37 decimal GB. |
| **8.73 million records processed** | 8,733,552 unique transactions reconciled independently through Spark and Trino, including schema and monetary totals. |
| **84.65% held-out F1** | Logistic regression on 1,200 held-out rows. Separate splits contain 4,800 training and 1,200 validation rows. |
| **8.22-second KServe cold start** | Recorded private serving acceptance after automatic scale-to-zero. |
| **271 tests passed · 86.12% coverage** | Recorded native regression run, with 7 opt-in skips. GitHub Actions runs the required qualification gates. |

**Stored data and processed data are different measures.** The successful batch pilot read 16 source objects totaling about 2 GiB. Full processing of the 100 GiB source inventory is excluded from the project scope.

See the [engineering record](docs/ARCHITECTURE.md) and [requirement status](docs/ROADMAP.md) for evidence, methodology and qualification boundaries.

## Architecture

<img src="docs/architecture/liquiditygraph.svg" width="100%" alt="LiquidityGraph end-to-end architecture showing streaming, batch, model lifecycle, serving, observability and OCI GitOps delivery">

<sub>[Edit the Draw.io source](docs/architecture/liquiditygraph.drawio)</sub>

- **Streaming** — Kafka transaction events feed Flink rolling features, Redis snapshots and FastAPI institution predictions.
- **Batch** — Airflow coordinates bounded OCI source staging into MinIO, Spark processing, durable Delta commits and independent Trino reconciliation.
- **Models and delivery** — DVC tracks dataset lineage, standalone Hera executes training, and MLflow records models. An owner-controlled, verified release bundle enters the inference image, which GitHub Actions publishes to OCIR and Argo CD promotes manually.

Private OKE workloads use sequential profiles within a **6 CPU / 24 GiB** configured ceiling. The diagram includes deferred capabilities whose status is documented in the engineering record.

## Features

These captures show the accepted five-page dashboard. Historical analytics, synthetic scenarios and current service responses are labeled in the interface. Services and online features can be unavailable in inactive workload profiles.

### Network Overview

Read institution-level transaction activity and a risk watchlist. Historical incoming and outgoing settlement amounts describe payment flows, rather than available cash balances.

<img src="docs/screenshots/dashboard-overview.png" width="100%" alt="Network Overview with incoming and outgoing settlement totals, institution table and transaction chart">

### Institution Risk

Select an institution and request a prediction from the existing API. The view exposes the classification threshold, prediction horizon and feature freshness, with explicit missing or stale snapshot states.

<img src="docs/screenshots/dashboard-risk-monitor.png" width="100%" alt="Institution Risk showing institution selection and an explicit unavailable feature snapshot state">

### Transaction Flows

Explore incoming and outgoing payments, net flow, counterparties and concentration with bounded, read-only Trino queries.

<img src="docs/screenshots/dashboard-data-explorer.png" width="100%" alt="Transaction Flows displaying bounded Trino counterparty analytics">

### Stress Scenarios

Compare existing normal and stressed synthetic feature vectors through the frozen model. Returned probabilities are scenario predictions, not observed risk history.

<img src="docs/screenshots/dashboard-stress-scenarios.png" width="100%" alt="Stress Scenarios comparing financial features and actual model predictions for normal and stressed synthetic inputs">

### Platform Health

Inspect model metadata, pipeline evidence and service metrics. Historical batch results and evaluation scores remain distinct from live service responses.

<img src="docs/screenshots/dashboard-platform.png" width="100%" alt="Platform Health with pilot reconciliation, model test F1 and pipeline execution evidence">

## Engineering

- **Streaming** — Kafka, Flink and Redis distribute events and materialize online features.
- **Batch processing** — Airflow, Spark, Delta Lake, MinIO and Trino provide orchestration, persistent tables and analytical queries.
- **Machine learning** — DVC, MLflow and standalone Hera preserve lineage and model history. FastAPI and KServe provide separate serving paths.
- **Infrastructure** — Terraform, OCI OKE, Helm and Argo CD define and operate the private deployment.
- **Observability** — Prometheus, Grafana, Loki and Tempo expose metrics, logs and traces. Evidently supports bounded drift demonstrations.
- **CI/CD** — GitHub Actions, Trivy and OCIR support tested releases, vulnerability checks, SBOMs and immutable image publication.

Deployment promotion requires manual authorization. Training does not automatically replace the champion model.

## Quick start

### Run locally

Use Python 3.14 and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/nhatminh06/liquiditygraph.git
cd liquiditygraph
uv sync --locked
uv run streamlit run liquiditygraph/dashboard.py --server.address 127.0.0.1
```

Open the local Streamlit URL printed in the terminal. The dashboard handles unavailable services explicitly. API, Trino, MLflow and Prometheus connections use existing loopback defaults and need the corresponding services or authorized private forwards.

### Access the private deployment

An authorized operator first establishes the existing private OKE API connection and selects its kubeconfig.

```bash
kubectl --kubeconfig "$OKE_KUBECONFIG" -n liquiditygraph \
  port-forward svc/liquiditygraph-dashboard 18504:8501
```

Open `http://127.0.0.1:18504` on that machine. For access through another computer, forward the same port over SSH. Cloud credentials and private service access are supplied separately.

### Reproduce the engineering checks

```bash
make check
```

The lockfile, DVC dataset pointer, model artifacts, Helm charts and Terraform sources preserve the implementation inputs. See the [reproduction and deployment instructions](docs/ARCHITECTURE.md#reproduce-deployments-without-replacing-accepted-releases). Private runtime evidence, cloud data and credentials are retained outside Git, so a fresh clone alone does not reproduce every cloud acceptance run.

## Limitations and license

This is an educational systems engineering project. Synthetic labels and held-out scores do not establish production financial-risk validity.

- Full 100 GiB dataset processing is excluded. The accepted batch result covers a bounded pilot.
- Full Kubeflow Pipelines runtime is deferred. Standalone Hera executed the training workflow.
- Automatic retraining and champion promotion are not implemented. CI consumes an owner-prepared, verified model bundle.
- Online features and optional interfaces depend on the active workload profile. Service availability shown in screenshots is historical.
- Security exceptions and unresolved earlier Spark candidate discrepancies remain documented in the [engineering record](docs/ARCHITECTURE.md). The accepted pilot is development-only and does not establish production security qualification.

Original LiquidityGraph code is [MIT licensed](LICENSE). Third-party dependencies and container components retain their own licenses and notices. MinIO is fetched and deployed separately, unmodified, and is not redistributed in this repository. Applicable AGPL or AIStor distribution terms remain with the selected distribution. Review third-party obligations before distributing binaries or modified services.
