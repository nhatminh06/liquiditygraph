# LiquidityGraph

**Financial risk intelligence and MLOps engineering portfolio**

LiquidityGraph is an educational platform for exploring synthetic liquidity-risk scenarios and the systems used to process, serve, and observe them. It combines event streaming, bounded batch analytics, reproducible model workflows, private inference, and GitOps delivery on Oracle Cloud Infrastructure (OCI).

Public financial observations, deterministic synthetic transactions, and simulated exposure relationships keep distinct provenance. Predictions demonstrate software behavior; they are not validated financial advice or production risk signals.

## Architecture

![LiquidityGraph end-to-end architecture](docs/architecture/liquiditygraph.svg)

<sub>[Editable Draw.io source](docs/architecture/liquiditygraph.drawio)</sub>

Workloads run in sequential profiles to stay within the existing 6 CPU / 24 GiB configured ceiling. The stored 100 GiB source dataset has not been processed in full.

## Deployed dashboard

The five-page Streamlit workstation centers Network Overview, Institution Risk, Transaction Flows, Stress Scenarios, and Platform Health. The refinement is pending private deployment; the screenshots below show the accepted v1.1.0 interface. The workstation runs privately on OKE with no public ingress. These sanitized captures show the deployed application and its actual service states; live Trino, MLflow, and Prometheus data are distinguished from historical model and batch results.

| Overview | Risk monitor |
|---|---|
| ![Deployed dashboard overview](docs/screenshots/dashboard-overview.png) | ![Deployed risk monitor](docs/screenshots/dashboard-risk-monitor.png) |

| Data explorer | Platform |
|---|---|
| ![Deployed Trino data explorer](docs/screenshots/dashboard-data-explorer.png) | ![Deployed platform view](docs/screenshots/dashboard-platform.png) |

## Verified results

| Area | Evidence |
|---|---|
| Inference release | v1.0.1 immutable image published by [GitHub Actions](https://github.com/nhatminh06/liquiditygraph/actions/runs/52156785356); five reference predictions passed parity. The deployed OKE inference service was verified Ready. |
| Batch integration | Airflow → Spark/S3A → MinIO → Delta Lake → Trino pilot processed 16 existing OCI objects totaling 2,147,484,543 bytes. Independent reconciliation matched 8,733,552 records, unique IDs, the expected schema, and 4,367,667,826,169,928 cents; Delta output was 148,961,968 bytes. |
| Smaller integration | A separate bounded run reconciled 10,000 records, 10,000 unique IDs, and 503,736 cents through Spark, MinIO-backed Delta, and Trino. |
| Model | Frozen v1.0.1 logistic model test F1 is 0.8465266559 on 1,200 held-out rows. Training used 4,800 rows; a separate 1,200-row validation split selected the threshold. |
| Dashboard | Private OKE acceptance exercised FastAPI predictions, bounded Trino analytics, MLflow metadata, and Prometheus readiness. The live Redis feature snapshot was unavailable in the batch profile and is shown as unavailable by the Risk Monitor. |
| Regression suite | The dashboard branch passed 260 tests, 7 opt-in skips, and 85.42% Python coverage. [PR #13 CI](https://github.com/nhatminh06/liquiditygraph/pull/13) passed; PR #13 merged at `3893d2c`, and v1.1.0 is published. |

The source Object Storage inventory contains 800 objects totaling 107,374,182,613 bytes. Its original objects remain preserved; the bounded pilots do not imply full-dataset processing.

## Demo run of about six minutes

1. **Network Overview:** load bounded historical transaction activity and refresh the live institution risk watchlist.
2. **Institution Risk:** show the unavailable Redis feature state in the current batch profile. Explain that the Kafka → Flink → Redis → FastAPI path has separate bounded acceptance evidence; do not present that evidence as a current prediction.
3. **Transaction Flows:** run a bounded, read-only Trino query and explain the synthetic transaction aggregates.
4. **Stress Scenarios / Platform Health:** compare existing synthetic vectors through the live API, then refresh current Prometheus values and MLflow run metadata. Show the dashboard’s explicit private operator links and status.
5. **Model lifecycle:** show DVC dataset lineage, the standalone Hera training workflow, MLflow registration, and the existing KServe inference deployment. Automatic retraining and promotion are not implemented.
6. **Batch and delivery:** show the Airflow/Spark/Delta pilot result, then the linked GitHub Actions release run, immutable OCIR publication, and manually synchronized Argo CD application.
7. **Limitations:** state that KFP runtime and full 100 GiB processing are deferred, and the project is educational rather than production-qualified.

## Technology

- **Application and streaming:** Python 3.14, FastAPI, Kafka, Flink, Redis, Streamlit
- **Batch and model workflows:** Airflow 3.4, Spark 4.1, Delta Lake 4.3, Trino 484, DVC, Hera, MLflow, scikit-learn
- **Cloud and delivery:** OCI Object Storage, OKE, OCIR, Kubernetes, Helm, Argo CD, GitHub Actions
- **Observability and checks:** Prometheus, Grafana, Loki, Tempo, pytest, Ruff, Trivy, CycloneDX

## Quick start

Requirements: Python 3.14 and `uv`.

```bash
uv sync --locked
make check
uv run streamlit run liquiditygraph/dashboard.py
```

The local dashboard binds to loopback. Its API, Trino, MLflow, and Prometheus panels use the existing local-forward defaults (ports 18085, 18086, 15000, and 19090); they need the corresponding services forwarded through an owner-approved private OKE path. Cloud services and credentials are not included in a checkout.

For the deployed private dashboard, an authorized operator first establishes the existing private OKE API path and kubeconfig, then runs:

```bash
kubectl --kubeconfig "$OKE_KUBECONFIG" -n liquiditygraph \
  port-forward svc/liquiditygraph-dashboard 18504:8501
```

Open `http://127.0.0.1:18504` on the machine running the port-forward. If accessing that machine from another computer over SSH, forward the local port over that SSH connection too. Argo CD promotion is manually authorized; no public ingress is configured.

## Project layout

```text
liquiditygraph/       API, dashboard, model, streaming and batch application code
streaming/            JVM streaming job
orchestration/        Airflow DAGs and locked environment
charts/               Helm application charts
infra/                OCI and OKE configuration
artifacts/            Qualified model and reproducibility assets
scripts/              Validation and operator helpers
tests/                Unit, contract and integration tests
docs/                 Architecture, roadmap and screenshots
```

## Limitations and licensing

LiquidityGraph is an educational simulation, not a production financial-risk service. Synthetic labels and predictions do not establish real-world model validity. The complete 100 GiB dataset remains unprocessed and full-dataset processing is excluded. Standalone Hera has executed the training workflow; the compiled KFP pipeline has no deployed KFP runtime. Training does not automatically replace the deployed champion.

The earlier MII.1 Spark candidate remains unresolved: the recorded config identity differs (`ce04adef…` scanned versus `8b0f1f91…` recorded), and the High finding count differs (65 versus 68). The separate MII.2 image completed the bounded private pilot under a digest-specific development exception covering 29 High findings and zero Critical findings. This is not production security qualification.

Original LiquidityGraph code is licensed under MIT. MinIO is an unmodified, separately fetched AGPL-3.0-or-later service and is not included in this repository; its license does not relicense original project code. Third-party dependencies and container components retain their own licenses and notices. Review those obligations before redistributing binaries or modified services.

Further course status, qualification evidence, and operational decisions are recorded in [the roadmap](docs/ROADMAP.md) and [architecture record](docs/ARCHITECTURE.md).
