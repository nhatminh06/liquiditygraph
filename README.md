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

### OCI development host

The separate [OCI Terraform module](infra/oci/main.tf) plans one AMD64 `VM.Standard.E5.Flex` host in a new dedicated compartment, restricted SSH, a private bucket, and a budget alert. It does not change the existing GCP module or local cluster. OCI-M1 verified authenticated access, `us-chicago-1`, AD-1 E5 quota, and a compatible pinned Ubuntu 24.04 image. The owner must confirm trial expiration and remaining credits in the OCI Console, plus the SSH source IP and public key, before apply. Keep the API private key outside this repository.

In `infra/oci`, supply `tenancy_id`, `region`, `availability_domain`, `ubuntu_image_id`, `admin_cidr`, `ssh_public_key`, `alert_email`, and `bucket_name` in an ignored `terraform.tfvars` file or through `TF_VAR_*`. Then run `terraform init -backend=false`, `terraform test`, `terraform plan -out=oci.tfplan`, and inspect the plan and current account costs before a separately approved `terraform apply oci.tfplan`. Do not place credentials in the plan or Git. Cloud-init installs pinned single-node K3s and Helm; containerd is the runtime. After the data volume is attached, inspect its device identity and run `sudo bash bootstrap/prepare-data-volume.sh DEVICE --initialize` only for the new blank volume. Use `sudo bash bootstrap/ghcr-secret.sh USERNAME NAMESPACE` to enter a read-only GHCR token interactively after creating the workload namespace. The existing Helm chart uses qualified image digests; activate only the course module workloads needed at each step.

To stop compute charges after workloads shut down cleanly, use `oci compute instance action --instance-id INSTANCE_OCID --action SOFTSTOP`. Boot and block volumes still incur storage charges while stopped. For final teardown, back up required data, empty the private bucket deliberately, inspect `terraform plan -destroy`, then run `terraform destroy` only with explicit owner approval.

OCI-M2 provisioned the reviewed development host in `us-chicago-1`. SSH to `ubuntu@147.224.206.23` with `~/.ssh/id_ed25519`; the Kubernetes API is reached through SSH with `sudo k3s kubectl`, and the only public ingress is SSH from the approved `/32`. The attached data volume is UUID-mounted at `/srv/liquiditygraph/data`, and new K3s local-path PVCs use its `k3s-storage` directory. The budget has actual-spend alerts at $112.50, $180 and $225; inspect current trial credits and expiration in OCI Billing & Cost Management. **Schedule teardown for January 21, 2027.**

OCI-M3 installed the private streaming release (`liquiditygraph`, revision 1) with Kafka, Flink, Redis, materializer and inference. The one-shot producer and Flink submission Jobs completed after Kafka became ready. The ignored `.build/oci-m3/values.yaml` records the exact simulation and immutable image references; `.build/oci-m3/evidence.json` records counts, parity, identities and recovery. The release uses the attached data volume for all three PVCs. Access the API privately through SSH and a local Kubernetes port forward, for example `ssh -L 8000:127.0.0.1:8000 ubuntu@147.224.206.23` followed on the VM by `sudo k3s kubectl -n liquiditygraph port-forward service/liquiditygraph-inference 8000:8000 --address 127.0.0.1`. The synthetic snapshot freshness policy is 300 seconds; repeat a bounded trial under a new simulation identity for later demonstrations. The chart's one-shot Jobs are not upgrade-safe: inspect completed Jobs and Flink state before changing simulation values or upgrading the release.

OCI-M4-R1 adds an OCI rendered workload budget check (`make oci-resource-check`), a bounded FastAPI HPA, and deterministic Evidently drift evaluation (`uv run --locked --group qualification python scripts/oci_drift.py`). The HPA is active in the private OCI namespace; the drift report uses the DVC-versioned 500-row reference. At that milestone, monitoring and NGINX were offline configuration only; the later development approval and deployment are recorded below. KServe later passed private OCI prediction parity, scale-to-zero and cold-start acceptance. The HPA object was applied directly so the existing Helm release and its completed one-shot Jobs were not replaced; reconcile that resource deliberately during a future approved chart upgrade.

The OCI development observability release (`lg-observability`, revision 10) now runs private Prometheus, Grafana, Loki, Alloy, Tempo, and NGINX. Rebuild its independent chart with `python infra/oci/build_observability_chart.py .build/oci-observability-chart`, then use `helm package` and install only after providing the `oci-grafana-admin` and `oci-nginx-auth` Secrets outside Git. The owner approved digest-specific HIGH exceptions for Prometheus, Loki, Tempo, Alloy, and NGINX through January 21, 2027; production gates remain strict. Kafka Exporter and Flink reporter scrapes remain deferred. The inference Deployment alone was patched to the telemetry image `ghcr.io/nhatminh06/liquiditygraph-inference@sha256:07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323` and private Tempo OTLP endpoint. Reconcile that targeted patch into the application Helm release before its next upgrade so the image and tracing settings are not reverted. Use an SSH tunnel to reach the private authentication gateway; never send Basic Auth over public plaintext HTTP.

The approved bounded batch profile uses Spark 4.1.4 / Delta 4.3.0 and Trino 484 on the same OCI host. It processed two existing Object Storage partitions: **268,435,719 physical bytes and 1,091,693 records**, independently verified against the JSONL input and queried through Trino. This is separate from the **107,374,182,613 bytes stored** in the full dataset. The immutable images and owner-approved development exceptions are recorded in `docs/ARCHITECTURE.md`; exceptions expire January 21, 2027. MinIO and Kubeflow remain blocked; KServe is independently qualified.

`infra/oci/spark-batch.yaml`, `trino-delta.yaml`, `batch-network.yaml` and `airflow-cloud-batch.yaml` define the finite sequential profile. Render its script ConfigMaps with `python scripts/oci_batch_configmaps.py --reference .build/final-five/batch-input/two-partition-reference.json`, then apply the rendered ConfigMaps and manifests **through the verified OCI SSH session**, never the local kubectl context. Input files must already be checksum-verified under `/srv/liquiditygraph/data/batch-final-five/input`; the reference comes from an independent JSONL read. The actual `liquiditygraph_cloud_batch` scheduler DAG passed `spark_delta` then `trino_verify`, including a new Delta write and independent SQL parity. The Airflow scheduler is limited to 200m CPU and starts Spark or Trino at 300m CPU, preserving the 6-vCPU aggregate ceiling. This finite qualification refuses to overwrite an existing Delta output; later runs require deliberate new Job and table identities.

```bash
oci compute instance action --instance-id ocid1.instance.oc1.us-chicago-1.anxxeljr2q22wcacbe4zaydotmdmy6v6sn7zoomdad6ztm6ge7ngilqcyq4a --action SOFTSTOP
oci compute instance action --instance-id ocid1.instance.oc1.us-chicago-1.anxxeljr2q22wcacbe4zaydotmdmy6v6sn7zoomdad6ztm6ge7ngilqcyq4a --action START
oci budgets budget budget get --budget-id ocid1.budget.oc1.us-chicago-1.amaaaaaa2q22wcaauvdibnhkitx6mmaljkybhydj3ugamp732eweys3autnq --query 'data.{amount:amount,actual:"actual-spend",forecast:"forecasted-spend"}'
ssh -i ~/.ssh/id_ed25519 ubuntu@147.224.206.23 'sudo tar -C /srv/liquiditygraph/data -czf - datasets' > .build/oci-data-backup.tgz
oci os object put --namespace axn1bzjvniqc --bucket-name liquiditygraph-artifacts-dev --file .build/oci-data-backup.tgz --name backups/oci-data-backup.tgz
terraform -chdir=infra/oci plan -destroy -out=../../.build/oci-destroy.tfplan
terraform -chdir=infra/oci show ../../.build/oci-destroy.tfplan
# After separate owner approval and deliberate bucket cleanup only:
terraform -chdir=infra/oci apply ../../.build/oci-destroy.tfplan
```

OCI Delta qualification uses `scripts/oci_delta.py` with delta-rs 1.2.1 and PyArrow 27.0.0. The bounded `write` operation creates 10,000 synthetic records; `read` verifies schema, integer-cent total, row count and history. Use a new table path for writes. Arrow 22.0.0 threaded readback reproduced exit 134 in three independent processes; non-threaded dataset scans exited cleanly in all three. Two separate OCI reader pods subsequently verified the persisted table with exit 0. The qualification table is outside the protected PVC directories. Evidence is in `.build/oci-fasttrack-phase2/delta-10000.jsonl` and `delta-pod-readbacks.txt`; this does not qualify Spark or MinIO integration.

OCI Airflow 3.4.0 dataset acceptance runs the existing DAG through LocalExecutor, the API server, DAG processor and scheduler. Two successful runs execute `generate → validate → features → qualify`, preserving the qualified dataset identity. `scripts/oci_airflow.py` is the bounded acceptance runner; `infra/oci/airflow-dataset.yaml` mounts it through the `airflow-acceptance` ConfigMap in `lg-batch`. Create that ConfigMap from the script, import the qualified image into OCI containerd under the manifest digest reference, and apply the Job through the verified OCI SSH session. No Service is created. The task image adds pinned NumPy 2.3.5 and Bash 5.3.9-r1 to the previously qualified Airflow base; `infra/oci/Dockerfile.airflow` uses a staged context containing `extra`, `liquiditygraph` and `dags`. Delta uses `infra/oci/Dockerfile.delta` with delta-rs 1.2.1 and patched PyArrow 27.0.0 staged under `extra`; `infra/oci/delta-reader.yaml` reads the existing qualification directory with host UID 1001. Runtime evidence and scans are retained in `.build/oci-fasttrack-phase2/`.

The private OCI MLflow registry is deployed independently with `infra/oci/mlflow.yaml` in `lg-registry`; access it through SSH forwarding to its ClusterIP port5000. The existing lifecycle helper registered both model version1 records and retrieved the exact qualified bundle. A fresh OCI anomaly trial now passed Kafka → running Flink → Redis materialization → online inference → isolated Kafka decision readback, with five fresh feature snapshots and direct/Redis prediction parity; this acceptance is independent of Knative Eventing. `scripts/oci_anomaly.py` remains a separate historical replay tool. The conservative dataset plan still budgets retained raw data, Delta data/version, scratch, logs and free-disk reserve; a separate one-copy, bounded-partition estimate fits the current OCI data volume, but generation remains disabled and physical bytes must be measured during any future run.


### Final integration profiles

Run the checked-in profile switcher only through the existing trusted OCI SSH session:

```bash
ssh -F /dev/null -i ~/.ssh/id_ed25519 -o BatchMode=yes -o StrictHostKeyChecking=yes ubuntu@147.224.206.23 python3 - batch < scripts/oci_workload_profile.py
```

Replace `batch` with `streaming` or `serving` to select those profiles. Streaming keeps the accepted Kafka/Flink/Redis/inference/materializer, observability, MLflow and Eventing workloads; it suspends independent serving controllers and Trino. Serving resumes the accepted KServe dependencies and leaves Trino suspended. Batch suspends serving dependencies and restores Trino; run the previously accepted finite Airflow/Spark workflow sequentially, without reusing existing output identities. The switcher checks the remote hostname, K3s version, disk reserve and live Pod limits, includes draining Pods before activation, and never deletes storage or changes Helm releases. Normal termination can take up to the upstream activator's600-second grace period; a resource-headroom wait is bounded at630 seconds. Keep profile switching under one operator and avoid concurrent HPA/load trials: the check is an activation gate, not a permanent aggregate resource controller. The `training` selection activates only the approved standalone Argo controller. Leaving training is refused while any workflow is Pending or Running. KFP remains separately gated.

| Course group | Actual accepted execution | Remaining gap |
|---|---|---|
| Streaming and serving | Kafka/Flink/Redis feature parity, inference/anomaly delivery, private Eventing, observability/authentication, Evidently and KServe zero/cold-start | No production financial or exactly-once claims |
| Batch | Airflow scheduler → Spark/Delta → Trino with independent parity;100GiB physically stored in800 OCI objects | Only268,435,719 bytes processed; no full-dataset processing or genuine MinIO integration |
| Training | Standalone Hera/Argo preprocessing → training → evaluation → private MLflow registration passed, with independent artifact and lineage readback | Kubeflow backend remains blocked; standalone Hera is not established as a course-approved substitute |
| Genuine MinIO | Deferred | Owner must provide AIStor license path; existing image HIGH gate also remains |

KFP's exact API-image CVE-2026-37236 exception was approved through January21,2027 for digest `sha256:5770810f8d91e312cd492bb7b779ec7e96c1b65e7397661c4e60afb710781a43` only. Inspection found the v1 dependency through Argo JSON utilities, with no v1 HTTP mux symbol; the actual HTTP mux is patched v2.34.0. This does not clear the image's27 HIGH findings or qualify backend supporting images. No KFP deployment or training pipeline PASS is claimed. The saved advisory assessment and approval are in ignored `.build/final-three/kfp-critical-exception-request.json`; profile runtime results and the native test log are under the same directory.


### Standalone Hera training acceptance

The repository course matrix explicitly requires Kubeflow Pipelines. No original course document establishing standalone Hera as an accepted substitute was found, so this acceptance does **not** complete Kubeflow compliance. Hera7.2.0 authors an Argo4.1.8 DAG; no Argo server/UI, KFP backend, database or metadata server is installed for this workflow. The owner approved CVE-2026-37236 only through January21,2027 for controller digest `sha256:87c01c73eb277bc16cf84ce24e3acbbbbaa16aa32be614ecad4bc2f8de803e51` and executor digest `sha256:b041871f5110d3233f95ccb5e69b3226e19cfad99f7e7d8745285a331efc29ee`. Each exact image scan has0 HIGH/1 approved CRITICAL; CycloneDX SBOMs and approval scope are saved under ignored `.build/hera/`.

Install matching Argo4.1.8 CRDs directly from the official namespace manifest, then apply `infra/oci/hera-runtime.yaml` through verified OCI SSH. It includes only the namespace controller, task RBAC, a1GiB training PVC and private network rules. Stage `data/training.jsonl` on that new PVC and verify SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`; create `hera-training-input` in `lg-training` from `scripts/hera_training_task.py` as `task.py` and `data/training.jsonl.dvc` as `training.jsonl.dvc`. Reuse the existing GHCR pull Secret without exposing its data. Generate a uniquely named DAG with:

```bash
UV_CACHE_DIR="$PWD/.build/uv-cache" uv tool run --from hera-workflows==7.2.0 --with pyyaml==6.0.3 python scripts/hera_workflow.py UNIQUE_WORKFLOW_NAME > .build/hera/workflow.yaml
```

Select `training` using the existing profile command and submit the generated Workflow through OCI SSH. Its four sequential stages use the qualified application image, deterministic DVC dataset and existing MLflow REST/artifact APIs. It registers a new candidate model, without promoting or replacing existing models. Use a fresh training PVC for a new independent run if earlier artifacts must be retained; never delete existing project PVCs. The successful run `lg-hera-20261226-r3` consumed7200 rows, evaluated1200 validation rows and registered version1 of `liquiditygraph-hera-lg-hera-20261226-r3`, MLflow run `fdcf808621f044948fea2bc5423c7572`. Independent download verified the86913-byte model artifact SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`, stored F1=0.8732782369146006, dataset identity and workflow tag. These are synthetic educational metrics.

The first trial failed on the Python package path; the second reached evaluation but registry ingress correctly refused the new namespace. The corrected complete third trial passed after setting the application path and adding only workflow-Pod-to-registry TCP5000 access. Training profile observed5.775CPU/13952MiB including its active task; after completion select `batch` to suspend the new controller and restore Trino. The dedicated training PVC and MLflow artifacts remain persistent. Machine-readable acceptance is `.build/hera/acceptance.json`.
