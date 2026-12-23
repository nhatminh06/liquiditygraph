# Development roadmap

Each gate requires logs, configuration revision, data provenance, measured resource use and a documented result. Dataset stages: 100 MB (M1), 1 GB (M6 boundary), 10 GB (M7), 50 GB and 110+ GB (M8). 10 GB and larger stages run only in cloud.

| Milestone | Scope | Dependencies | Deliverables | Acceptance gate | Evidence | Resource budget | Exclusions |
|---|---|---|---|---|---|---|---|
| M0 | Foundation and dependency qualification | None | Architecture decisions, matrix and qualification plan | Five-file bootstrap, verified links and local commit | Commit, checked links, syntax and execution report | Documentation only | No installed infrastructure |
| M1 | Financial data contracts and ML baseline | M0 | Provenance schema, public source inventory, 100 MB synthetic sample, baseline and notebooks | Contracts and reproducible baseline; coverage >80% | Versioned run log, metrics and review record | <1 GB local data; <=2 GB RAM | No production risk claim |
| M2 | Batch data platform | M1 | Qualified MinIO, Spark, Delta Lake, Trino and Airflow in isolated profile | Batch replay, persistence and query agreement | Versioned run log, metrics and review record | <=8 GB containers; <=1 GB local data | No concurrent streaming stack |
| M3 | Streaming data platform | M2 | Kafka, Flink windows and Redis feature delivery | Late-event replay and online/offline parity | Versioned run log, metrics and review record | <=8 GB containers; <=1 GB local data | No full stack |
| M4 | Kubernetes and GitOps | M3 | kind, Helm, Argo CD, monitoring and approved CI promotion | Drift, rollback, auth, HPA, trace and logging tests | Versioned run log, metrics and review record | <=8 GB containers; one profile | No GKE |
| M5 | Advanced MLOps and event-driven serving | M4 | KServe, Kubeflow, Knative, Evidently and MLflow retrieval | Scale-to-zero, pipeline and anomaly event evidence | Versioned run log, metrics and review record | <=8 GB containers; one profile | No cloud qualification |
| M6 | Financial graph and Rust simulation | M1 | Simulated graph, contagion scenarios and Monte Carlo engine | Seeded replay and sensitivity checks | Versioned run log, metrics and review record | 100 MB to 1 GB local | No real exposure claims |
| M7 | Cloud integration | M2-M5 | GKE, GCS, Artifact Registry and cloud profile tests | MinIO, Flink, Spark and Airflow cloud logs | Versioned run log, metrics and review record | Approved cloud budget; 10 GB stage | No 110 GB yet |
| M8 | Greater-than-100-GB data qualification | M7 | Cloud-only 50 GB then 110+ GB dataset run | Inventory >100 GB, reproducible jobs and cost metrics | Versioned run log, metrics and review record | Cloud only; zero local large data | No local 10/50/110 GB |
| M9 | Reliability, security and performance evaluation | M5-M8 | Failure drills, scans, policy and load results | SLO, recovery, vulnerability and cost evidence | Versioned run log, metrics and review record | One profile; approved cloud budget | No unreviewed production deployment |
| M10 | Final release and course demonstration | M9 | README, evidence index and videos | Complete module workflow demonstration | Versioned run log, metrics and review record | Documentation and bounded replay | No new platform features |

## Course requirements (provisional)

| Module | Requirement | Milestone | Acceptance evidence | Status |
|---|---|---|---|---|
| I | Python and Pytest coverage strictly above 80% | M1 | Coverage report >80% and tests pass | Planned |
| I | Automated testing followed by image building | M4 | CI log shows test gate before build | Planned |
| I | Manual deployment authorization | M4 | Approval record precedes promotion | Planned |
| I | Prometheus and Grafana system monitoring | M4 | Metrics and dashboard capture | Planned |
| I | Evidently data drift monitoring | M5 | Drift report on baseline and shifted sample | Planned |
| I | Distributed tracing | M4 | Cross-service trace in Tempo | Planned |
| I | Centralized logging | M4 | Correlated logs in Loki | Planned |
| I | FastAPI preprocessing and postprocessing | M1 | API contract test covers both | Planned |
| I | Horizontal Pod Autoscaling | M4 | Load test records replica change | Planned |
| I | KServe scale-to-zero | M5 | Idle zero and cold-start trace | Planned |
| I | NGINX authentication | M4 | Unauthorized request denied | Planned |
| I | Kubernetes infrastructure as code | M4 | Reproducible cluster manifests | Planned |
| I | MLflow and DVC versioning | M1 | Model and data revision linked | Planned |
| I | Model retrieval from MLflow during image build | M5 | Build log and immutable model version | Planned |
| I | Helm | M4 | Chart lint and installed release | Planned |
| I | Cloud Kubernetes deployment | M7 | GKE acceptance run | Planned |
| I | Notebook-based EDA, preprocessing, modeling and deployment preparation | M1 | Four reproducible notebooks or clearly separated sections | Planned |
| I | GitHub feature branches, pull requests and documentation | M4 | Reviewed PR and updated docs | Planned |
| II | Genuine MinIO | M2 | Provenance and persistence test | Planned |
| II | Trino | M2 | Query Delta table | Planned |
| II | Delta Lake | M2 | Read/write and schema test | Planned |
| II | Spark batch processing | M2 | Deterministic batch output | Planned |
| II | Kafka or qualifying broker | M3 | Replayable event log | Planned |
| II | Flink streaming with window processing | M3 | Late-event window test | Planned |
| II | Airflow orchestration | M2 | DAG retry evidence | Planned |
| II | Feature distribution | M3 | Offline/online feature parity | Planned |
| II | Actual cloud qualification of MinIO, Flink, Spark and Airflow | M7 | Cloud logs for all four | Planned |
| II | Dataset exceeding 100 GB | M8 | Cloud dataset inventory >100 GB and query evidence | Planned |
| II | README and complete workflow demonstration video | M10 | README and recorded end-to-end demo | Planned |
| III | API serving | M1 | Contract and response test | Planned |
| III | KServe | M5 | Inference deployment evidence | Planned |
| III | Kubeflow Pipelines | M5 | Pipeline run and artifact lineage | Planned |
| III | Knative Eventing-based logging | M5 | Event trace to log sink | Planned |
| III | Knative-based real-time anomaly detection | M5 | Event-to-alert test | Planned |
| III | GKE deployment | M7 | Cloud cluster qualification log | Planned |
| III | Cloud object storage for model artifacts | M7 | GCS object checksum and access test | Planned |
| III | README and complete workflow demonstration video | M10 | README and recorded end-to-end demo | Planned |

## Progress and blockers

M0.0 documentation bootstrap is complete. M0.1 broad dependency investigation remains unfinished; qualify infrastructure dependencies when their implementation milestones begin. M0.2 establishes the Python development foundation with locked uv dependencies, lint, formatting, coverage and CI; hosted CI remains unverified until a remote run. Docker daemon access remains blocked, and the course matrix awaits comparison with original documents. Future milestone progress belongs here, with reproducible evidence linked when generated.

M1.0: synthetic USD contracts, deterministic generator, settlement, streaming JSONL and CLI implemented. Local tests and the 81% coverage gate pass. Bounded 1k/10k/100k event trials used about 0.24/2.40/23.99 MB output and peak child RSS about 20.8 MB. Larger data, public-source contracts, notebooks, and ML baseline remain M1 work. M0.1 broad dependency research remains deferred to each implementation milestone.

M1.1 PARTIAL: independent replay and bounded reference features/labels implemented; nine tests pass with 95.88% coverage. A 3,000-event trial yielded 150 rows, with positive counts normal 0/50, pressure 10/50, elevated 20/50; normal is single-class. Runtime 0.164 seconds, peak process RSS 28,096 KiB; JSONL total below 1 MB. Remaining gates: live public-data retrieval/FDIC investigation, source availability integration, ML compatibility assessment, comprehensive boundary/corruption tests, and stronger label-oracle tests. Do not treat these as completed course requirements.

M1.1-R1 PARTIAL: 23 tests, 97.17% coverage; corruption and manual feature/label boundaries verified, availability join implemented. Genuine FRED and FDIC bounded retrieval succeeded; unknown publication dates prevent historical joins. Consistent five-institution pressure trials (seed 42, 10-second intervals, initial 1000 cents, max amount 100 cents), ten minute-spaced prediction times: 3k/10k/100k events completed generation, replay, feature/label construction and deterministic comparisons in 0.134/0.433/4.429 seconds, process high-water RSS 29,116/29,116/48,708 KiB. Each yielded 50 rows and 10 positive labels; largest JSONL 25,892,318 bytes. Peak RSS is cumulative within one process, not isolated per-trial memory. Feature list/iterator parity passed, but a full independent optimized-reference oracle and incremental label pipeline remain pending. M1.2 can proceed on bounded synthetic data with these limitations; external-data qualification remains incomplete.

M1.2 implemented: 7200 synthetic rows from 36 independent runs. Training 24 runs/4800 rows/1065 positive; validation 6/1200/361; test 6/1200/285. Seed-42 repeated fitting reproduced dataset and model checksums and inference exactly. Test average precision: prevalence 0.2375, persistence 0.5131, logistic 0.9417, histogram 0.9518. Not-currently-stressed test subgroup: 1097 rows/182 positive; logistic AP 0.8603, histogram 0.8863. Both fitted models missed the six normal-scenario positives at validation-selected thresholds. These are correlated synthetic samples and do not establish financial predictive validity. Core modeling, fit-only-on-train preprocessing, validation-only threshold choice, trusted artifact round trips and resource checks passed. M1.3: notebooks, MLflow and DVC; external data and distributed scalability remain pending.

M1.3 PARTIAL: all four fresh-kernel notebooks executed; DVC feature dataset push/isolated retrieval/regeneration matched checksums; SQLite MLflow tracked four baselines and registered logistic/histogram version 1. Validation F1 selected logistic champion (0.873278), histogram challenger (0.863568); fresh-process exact-version retrieval succeeded. Core lifecycle test suite passes. Remaining: comprehensive notebook content/plots and automated notebook regression gate, strict binding of DVC-restored data to fitting, complete lifecycle metadata assertions and registry corruption tests. M1.4 should await these lifecycle acceptance gates; no cloud/deployment qualification claimed.

M1.3-R1 PARTIAL: direct training from isolated DVC-restored data and actual consumed lineage verified; validation promotion uses that same data. Actual localhost server stop/restart and exact-version retrieval passed. All four expanded notebooks passed with rendered plots and assertions; peak process-tree memory 415 MiB. Thirty regression tests pass at 92.09% coverage. Remaining qualification gaps include complete rejection coverage for dataset-version/schema metadata and promotion requests, independent server-restart inference parity assertion, and connecting notebook modeling/deployment entirely through the consumed-data experiment instead of their legacy generated-data demonstration. M1.4 remains pending these acceptance gates.

M1.3-R2: **M1_3_PASS**. Three final gates closed: final-code HTTP server stop/restart with artifact proxy and exact prediction parity; focused dataset/model/promotion rejection tests; four fresh-kernel notebooks connected through the shared verified DVC-to-training-to-registry manifest. 45 tests, 92.35% coverage, lint/format/whitespace gates pass. No background services, cloud resources or generated artifacts committed. M1.4 may proceed when authorized; external-data validity and production authentication remain outside this local qualification.

M1.4 **M1_4_PASS**: versioned FastAPI single/batch inference, verified immutable startup loading and lineage, bounded admission/body/batch protection, structured logs and metrics qualified. Fifty-five tests at 93.20% coverage, real Uvicorn single/16/64-row parity and concurrency 1/4/8/16 trials passed; overload rejections are documented. Serving continued after MLflow shutdown. All four notebook regressions passed. Numerical parity tolerance is 1e-14; labels/thresholds are unchanged. Remain local/synthetic only; no production capacity or real financial validity claimed. M1.5 may proceed only when authorized; containerization and Kubernetes remain unstarted.

M1.5 **M1_5_PARTIAL**: digest-pinned candidate built; verified MLflow bundle incorporated; hardened non-root container health/inference/metrics/parity/shutdown/restart checks passed. Trivy scan and SBOM executed: 42 HIGH/2 CRITICAL findings block release. Scanner cache/image/build growth reaches the 3 GiB target; stopped further heavy work. Full test suite 56 passed at 91.89%; four notebooks passed, total 18.229 seconds, 440786944-byte process-tree peak. CI YAML validated locally; hosted scanner provisioning, approved release path, full CI inference and complete resource/corruption qualification remain pending. M2 distributed deployment is not ready; resolve security/resource and CI gates first. No image publication, push or merge.

M1.5-R1 **M1_5_PARTIAL**: one bounded Trixie alternative removes both CRITICAL findings and Python-tooling findings but retains 53 HIGH OS findings with no listed fixes. Baseline preserved. Incremental image/build-cache usage ~1.52 GB exceeds the 1 GB target; no further builds or runtime qualification. CI Trivy checksum provisioning, guarded manual release preparation and reusable inference smoke checks implemented; hosted execution remains unverified. Tests: 56 passed, 91.52% coverage; all four notebooks passed. No security-qualified release image exists; M2 deployment remains blocked pending vendor fixes/storage decision and final scan/runtime/CI acceptance. No push, merge or publication.

M1.5 deferral: **M1_5_PARTIAL** remains. Inference release blocked: Bookworm 42 HIGH/2 CRITICAL; Trixie 53 HIGH/0 CRITICAL, runtime pending; hosted CI pending. No exception, rejected-image execution or publication authorized. Independent infrastructure development is approved separately from integrated release readiness.

M2.0 **M2_0_PARTIAL**: Bronze S3 interface implemented using boto3, streaming bounded file transfers, deterministic immutable keys, generator manifest preservation, metadata/listing and SHA-256 verification. Full tests: 61 passed/91.35% coverage; mocked integrity/duplicate/credential/authorization/failure cases passed. Genuine MinIO runtime BLOCKED: archived upstream Community distribution lacks an established maintained, verifiable security-qualified candidate in this pass. No runtime started, persistence/restart/TLS/encryption/access-control qualification claimed. M2.1 may investigate batch contracts/client parity independently when authorized; Spark deployment and integrated release remain blocked pending MinIO distribution/security qualification. Stop at M2.0.

M2.1 **M2_1_PARTIAL**: implemented batch schemas, independent deterministic duplicate/reconciliation contracts and hand-calculated rolling parity fixtures, plus unexecuted Spark SQL feature/Delta ingestion adapters. Security runtime qualification blocked: existing Spark candidate scan could not initialize the ~973 MiB Java DB due to temporary-storage exhaustion; alternative Spark 4.0.5/Delta 4.0.1 documentation evaluated without downloads. No Spark execution, actual Delta writes/history/restart/idempotency or 1k/10k/100k runtime benchmark claims. Tests: 63 passed/87.98% coverage; four notebook regressions passed. M1.5 release and M2.0 MinIO blockers preserved. Next step is a bounded security-qualified runtime/storage decision, then execute adapter/parity/persistence trials. Stop before M2.2 Trino.

M2.1-R1 **M2_1_PARTIAL**: scanner storage root cause fixed with persistent workspace cache/TMPDIR and verified reuse of current Java DB. Full Java/OS/Python scan completed on existing Spark candidate:154 HIGH/5 CRITICAL; one official Spark4 alternative:1012 HIGH/61 CRITICAL. Both rejected without execution. make scan-spark fails closed; SBOM/database identities recorded. Cache3.4 GiB, project~4.1 GiB, free disk79 GiB; revised scanner/JVM plan stayed within observed limits. Tests63 passed/87.98%; four notebooks passed. Actual Spark/Delta/parity/history/persistence/performance gates remain blocked by security, not temporary storage. Preserve M1.5/M2.0 blockers; stop before M2.2.


M2.2 **M2_2_PARTIAL**: minimal parameterized Gold SQL contracts implemented for interval volume, cash flow, rejected rates, observed stress pressure, synthetic counterparty payment summaries and concentration. Independent hand fixtures/SQLite and existing Python feature references pass; 68 tests, 88.16% coverage, Ruff gates and four fresh-kernel notebooks pass. One immutable Trino 484 Linux amd64 candidate scanned: 25 HIGH/0 CRITICAL (8 Java/17 Go; OS coverage unestablished), rejected without execution. Candidate identity, SBOM/scan hashes, connector prerequisites and findings are preserved in architecture. No actual Trino SQL, restart, Delta interoperability or performance qualification claimed. M1_5_PARTIAL, M2_0_PARTIAL and M2_1_PARTIAL persist, including both Spark security rejections. Cache3.4 GiB/project~4.1 GiB/free79 GiB; no new dependencies or containers. PASS requires a fully security-qualified Trino runtime, genuine qualified Delta writer/catalog and actual interoperability tests. Independent M3 contracts can proceed only when authorized; integrated deployment remains blocked. Stop after M2.2; no Kafka work begun.


M3.0 **M3_0_PASS**: versioned deterministic synthetic transaction events, bounded idempotent Kafka producer and manual-offset consumer with persistent receipt/conflict checks implemented. Reused CogniFlow Kafka recipe knowledge read-only; exact existing Kafka4.4.0 amd64 image `aca2f35d81fc…` freshly scanned with Trivy0.77.0: 0 HIGH/0 CRITICAL across Alpine and Java; SBOM/identities and reproduction recorded in architecture. Actual isolated KRaft lifecycle passed 1k/10k acknowledgements, payload/key ordering, zero lag, offset persistence, consumer/broker restart, 11,002-record replay (11k unique/2 duplicates), malformed-event rejection and connection-failure recovery. Final full suite with broker enabled:74 passed/89.18% coverage; four fresh-kernel notebooks and Ruff gates pass. Sampled broker peak455.6 MiB, 2 GiB cap, 7,800 KiB allocated data; test resources removed. Full lockfile scan additionally exposes existing orjson3.13.0 2 HIGH/1 CRITICAL advisories with no listed fixes; broader application release remains unqualified. Preserve M1.5/M2.0/M2.1/M2.2 blockers. M3.1 stateful Flink work may proceed only on separate authorization and fresh runtime qualification; no Flink execution or integrated/production readiness claimed. Stop after M3.0.
