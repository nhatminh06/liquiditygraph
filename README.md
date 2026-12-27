# LiquidityGraph

LiquidityGraph is an educational financial risk and MLOps platform. Deterministic synthetic transactions, public observations and simulated exposures carry distinct provenance. Synthetic model scores demonstrate software behavior and make no production financial validity claim.

- [Course matrix and unresolved requirements](docs/ROADMAP.md)
- [Current OCI architecture and historical qualification evidence](docs/ARCHITECTURE.md)

## Verified scope

| Path | Actual acceptance | Boundary |
|---|---|---|
| Streaming | Kafka → Flink windows → Kafka features → Redis → FastAPI; independent feature/prediction parity, fresh anomaly decisions and restart recovery | Protected persistent services; no exactly-once claim |
| Batch | Actual Airflow scheduler DAG → Spark4.1.4 / Delta4.3.0 → Trino484; independent counts, schema and integer-cent totals | Two staged partitions only; no full-dataset processing claim |
| Training | Hera7.2.0 / Argo4.1.8 DAG: preprocessing → training → evaluation → private MLflow registration | Standalone Hera PASS; Kubeflow compliance unresolved |
| Serving | Private KServe prediction parity, automatic scale-to-zero and8.26-second cold start; qualified model bundle | Custom application serving contract; no automatic model promotion |
| Observability and authentication | Prometheus targets/queries, Grafana data, searchable Loki logs, Tempo traces and trace/log correlation; NGINX401/authorized200; HPA and Evidently qualification | Kafka Exporter, Flink reporter metrics and advanced cross-service traces deferred |
| Eventing | Private Knative channel delivered anomaly decisions with identity/payload parity | Best-effort delivery, not durable/exactly-once |

Keep these three data quantities separate:

| Dataset | Physical size / records | What was verified |
|---|---|---|
| Stored synthetic transactions | **107,374,182,613 bytes**,800 OCI objects,436,677,643 records |100GiB generation, object inventory/checksums and independent sample readback |
| Processed batch subset | **268,435,719 bytes**,**1,091,693 unique records** | Spark/Delta and Trino counts/totals/schema matched independent JSONL references |
| DVC training dataset | **7,200 rows**;1,200 validation rows | Exact DVC SHA-256, deterministic training, stored metrics/model artifact and lineage |

The independent MLflow artifact readback for workflow `lg-hera-20261226-r3` verified86,913 model bytes with SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`. Registry model `liquiditygraph-hera-lg-hera-20261226-r3` version1 belongs to run `fdcf808621f044948fea2bc5423c7572`. Synthetic validation F1 was0.8732782369146006. Registration creates a candidate and does not replace the deployed model.

## Development and verification

Use the locked Python3.14 environment: `uv sync --locked --all-groups`, then `make check`. Coverage must remain at least81%. `make helm-schema` and `make argocd-schema` validate offline deployment contracts. `make notebooks` is a separate fresh-kernel demonstration; it is not required for routine publication edits. Application images and third-party runtimes require their existing security/qualification gates before promotion.

Local host limits remain8GiB aggregate containers,40GiB project storage and30GiB free disk target. Existing kind workloads are protected. Never deploy the full cloud stack locally. GCP Terraform remains under `infra` and must not be removed or applied as part of OCI publication.

## OCI access and sequential profiles

The existing VM is `ubuntu@147.224.206.23` in `us-chicago-1`, using the approved `~/.ssh/id_ed25519` key and verified SSH host key. Preserve strict host verification. All Kubernetes operations use remote `sudo k3s kubectl`; never rely on the local kubectl context. Existing releases are `liquiditygraph` revision1 and `lg-observability` revision10. Full application Helm reconciliation is deferred after failed upgrades; do not retry upgrades or replace StatefulSets during demonstrations.

The attached data volume is mounted at `/srv/liquiditygraph/data`; the private bucket is `liquiditygraph-artifacts-dev`. OCI limits are6vCPU/24GiB aggregate workload limits and30GiB minimum free disk. The profile switcher checks hostname, K3s version, disk and live Pod limits, reserves activation capacity and counts draining Pods. It does not continuously control aggregate resources: use one operator and no concurrent load/HPA experiments.

```bash
ssh -F /dev/null -i ~/.ssh/id_ed25519 -o BatchMode=yes -o StrictHostKeyChecking=yes \
  ubuntu@147.224.206.23 python3 - batch < scripts/oci_workload_profile.py
```

| Selection | Independent components | Persistent base |
|---|---|---|
| `streaming` | Trino, serving and training controllers suspended | Kafka/Flink/Redis/inference/materializer, observability, MLflow and Eventing retained |
| `batch` | Trino restored; finite Airflow/Spark stages execute sequentially | Same base and all data retained |
| `serving` | KServe, cert-manager, Knative Serving and Kourier resumed; Trino suspended | Same base; model bundle unchanged |
| `training` | Approved namespace-only Argo controller resumed; one task at a time | Same base; DVC/model artifacts preserved |

Leaving training is refused while a workflow is Pending or Running. Normal upstream termination grace is respected; headroom waits are bounded at630 seconds. Current final selection is batch. No profile deletes a PVC or dataset object.

## Reproduce deployments without replacing accepted releases

Source definitions and exact immutable image references are under `infra/oci`. Existing runtime evidence and operator inputs under ignored `.build` must be securely retained or transferred to another authorized operator; a fresh clone alone does not reproduce saved plans, model bundles, patched runtime staging contexts or approvals. Review image exception expiry before any new execution. Do not rerun Terraform apply to demonstrate the platform.

1. **Streaming:** use the recorded qualified images and simulation configuration from `.build/oci-m3/values.yaml` and later fresh-anomaly evidence. Coordinate producer, running Flink state and Redis clients under one simulation identity. `scripts/oci_anomaly.py` and `oci_anomaly_eventing.py` contain bounded acceptance adapters. Do not repeat one-shot Jobs or modify Flink merely to demonstrate existing results.
2. **Observability:** `infra/oci/build_observability_chart.py` renders the separate observability chart from monitoring, logging/tracing and auth definitions. Secret names are references; credentials remain external. Existing release10 is accepted. No application chart upgrade is needed to query it.
3. **Batch:** `scripts/oci_batch_configmaps.py --reference .build/final-five/batch-input/two-partition-reference.json` prepares script/reference ConfigMaps. The two input partitions must already be staged and checksum-verified under `/srv/liquiditygraph/data/batch-final-five/input`. `infra/oci/airflow-cloud-batch.yaml`, `spark-batch.yaml`, `trino-delta.yaml` and `batch-network.yaml` reproduce the accepted independent profile. Fresh executions need new Job and Delta output identities; the accepted finite workflow refuses to overwrite an existing table. Preserve the accepted image aliases in OCI containerd. Earlier Airflow dataset and independent Delta manifests remain useful provenance and regression fixtures.
4. **Serving:** `scripts/oci_kserve_profile.py` renders approved saved upstream manifests. Install matching CRDs before core resources; controller-owned webhook rules can conflict on reapply, so do not force ownership. `infra/oci/kserve.yaml` and `kserve-network.yaml` define the accepted private custom-container service. Accepted images/model contents remain frozen.
5. **Training:** matching Argo4.1.8 CRDs come from the official namespace release manifest; `infra/oci/hera-runtime.yaml` contains the namespace controller, executor configuration, RBAC, a1GiB training PVC and private network policies. No Argo server/UI, KFP database or metadata server is installed. Stage `data/training.jsonl` on the dedicated training PVC, verify SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`, and create `hera-training-input` from `scripts/hera_training_task.py` as `task.py` and the DVC pointer as `training.jsonl.dvc`. Reuse GHCR pull access through a namespaced Secret without printing it. A new independent run must use a fresh PVC/reference in its rendered Workflow if earlier output must be retained. Author with:

```bash
UV_CACHE_DIR="$PWD/.build/uv-cache" uv tool run --from hera-workflows==7.2.0 \
  --with pyyaml==6.0.3 python scripts/hera_workflow.py UNIQUE_WORKFLOW_NAME \
  > .build/hera/workflow.yaml
```

Select training, review the generated Workflow and submit it only through the trusted OCI session. The four tasks use the existing qualified application image; registration uses the private MLflow REST/artifact API. Return to batch after verifying success.

## Private end-to-end demonstration

1. Show remote node health, Helm revisions, protected PVC UIDs, free disk and the selected profile. Show the100GiB object inventory evidence without downloading or regenerating the dataset.
2. Show the streaming graph, five independently verified feature snapshots, fresh anomaly evidence and matching Eventing receipt IDs. A historical snapshot may exceed the300-second freshness policy; show saved fresh acceptance rather than presenting a stale snapshot as current.
3. Through an SSH tunnel and remote localhost port forwarding, show NGINX unauthorized rejection and authorized prediction; query Grafana/Prometheus and correlate one saved request ID/trace ID in Loki/Tempo. Keep Basic Auth inside the encrypted SSH connection. Rotate/enter credentials outside Git.
4. Select batch. Show the accepted Airflow DAG task ordering and Spark/Delta/Trino evidence for1,091,693 records. A read-only SQL demonstration may query the existing table; do not claim the entire100GiB was processed.
5. Select serving to show the existing private InferenceService and its recorded prediction parity/zero/cold-start evidence. Do not repeat qualification unless a new demonstration run is deliberately authorized and resources fit.
6. Select training to show the successful Hera DAG, four task logs, MLflow run/version, metrics and artifact checksum. Existing accepted run inspection does not require resubmission. Standalone Hera is not labeled Kubeflow.
7. Restore batch, confirm Trino Ready, protected PVC UIDs unchanged and resource limits respected. Retain bounded evidence outside Git.

Historical acceptance evidence is indexed in the architecture/roadmap: `.build/oci-m3/`, `.build/oci-m4/`, `.build/oci-fasttrack-phase2/`, `.build/final-five/`, `.build/oci-dataset/`, `.build/final-three/` and `.build/hera/`. Do not delete those directories during publication cleanup.

## Security, finances and remaining course gaps

Production image gates remain strict. Owner-approved development exceptions are specific to immutable digests and CVEs and expire no later than January21,2027. Argo4.1.8 controller and executor each have0 HIGH/1 explicitly approved CRITICAL; their approval does not cover another image. Exact scan/SBOM records and other image approvals are preserved in the evidence and architecture. A public repository does not make these images production-qualified.

`.gitignore` excludes generated data/models, local `.build` evidence, credentials, private keys, licenses, Terraform variables/plans/state and kubeconfigs. Ignore rules protect ordinary staging, not forced adds; inspect staged files and history before publication. Never commit tokens, Secret data, credentials, license contents or private runtime dumps. Keep DVC pointer files and dependency locks tracked. Terraform state is sensitive and remains external.

| Unresolved requirement | Exact boundary |
|---|---|
| Kubeflow Pipelines | API image has a scoped approved CRITICAL exception but27 unapproved HIGH findings and supporting-image gates. No KFP pipeline executed. Instructor confirmation is needed if standalone Hera is proposed as a substitute. |
| Genuine MinIO | AIStor license path unavailable; its image HIGH approval remains separate. OCI Object Storage is not claimed as MinIO acceptance. |
| GCP-specific requirements | GKE, GCS and Artifact Registry cloud acceptance remain unexecuted. OCI does not satisfy explicitly GCP-specific wording. Existing GCP Terraform is preserved and no GCP resources were provisioned. |
| Full-scale processing / submission |100GiB storage is accepted; full100GiB Spark/Trino processing is not. Final course video, pull request review and instructor acceptance remain submission tasks. |

Spending target remains$225 with$75 reserve from owner-confirmed$300 trial credits. Budget alerts are not hard caps; inspect OCI Billing for actual balance. Trial expiration is January23,2027 and teardown target January21,2027. Stopped compute still incurs storage charges. Start/stop/destroy procedures remain in the architecture and Terraform module; shutdown, destroy, publication, push and merge require explicit owner authorization.


## Publication and merge readiness

The publication review covers30 local implementation commits since local `main` (`8822be15e…`) through baseline `52857a0f…`; local main is an ancestor of the branch. The application/dependency changes, OCI infrastructure, private observability/authentication, bounded batch, dataset uploader, anomaly/Eventing integration, serving and standalone training changes have native regression coverage. Final native verification:201 passed/7 existing opt-in skips,86.11% coverage; Ruff/format passed; Helm validated39 resources over7 renders, including rejected negative fixtures; Argo CD schema/manual-promotion policy and OCI Terraform format/validate passed. GCP Terraform is unchanged, and the Flink savepoint branch/commit are preserved.

Ready for a human-reviewed integration PR; no push, PR publication or merge has been performed. Review the deferred application Helm reconciliation before any future release upgrade: accepted live values and immutable StatefulSet constraints are not reconciled by merging source. Retain externally stored image recipes, approvals, model bundles, Terraform state and runtime evidence. Confirm exception expiry and billing/teardown dates before promotion. The course gaps above remain unresolved; a passing repository suite is not full course completion. Hosted CI and a review against a newly fetched remote main have not been repeated for this local preparation.

No source/configuration file was deleted where historical qualification or deployment references still exist. Redundant README milestone narration was consolidated here; the architecture/roadmap retain historical evidence. The bounded credential-pattern review found no private-key/common-token patterns in tracked files or the branch commit diff history, and ignore checks passed for sensitive/generated paths. This is not an exhaustive secret-detection guarantee; forced adds can bypass ignore rules. Review the exact staged diff and any future visibility change separately. Machine-readable verification and checksum evidence are retained in ignored `.build/publication/merge-readiness.json`.

## M5 OKE migration — infrastructure accepted, workloads pending

Current status (2026-12-27): the owner approved both saved plans below. The bastion rule applied; OKE created12 managed resources, but all four repository creates failed because OCI returned `Setting isImmutable is not currently supported`. Image pushes started before that failure was confirmed and auto-created four private repositories in tenancy root. This placement deviation was corrected only after separate preparation/apply approvals: `.build/m5/registry-recovery.tfplan`, SHA-256 `1471041ef2eb891f7c6e8693e91fadea57260953fe8e9f8402924fb629be3f63`, performed0 creates/4 in-place compartment-and-tag updates/0 destroys. All four repositories are now in `liquiditygraph-oke`. Server-side tag immutability is unavailable and explicitly waived for this migration; references must use verified digests, with unused-tag checks before publication. The historical readiness proposal below is superseded by these actual results.

The Basic cluster is ACTIVE, private API `10.72.2.89:6443`, worker `10.72.3.122` Ready atv1.35.10 with no public IP; allocatable CPU7803m and memory29038212Ki. Authenticated access uses isolated `.build/m5/oke.kubeconfig` and a localhost-only SOCKS tunnel through the trusted original VM; TLS verification remains enabled. Qualified inference/Kafka/Flink/Redis indexes, platform/attestation manifests, configurations and every layer were independently pulled from OCIR and SHA-256 verified; graph details are in `.build/m5/registry-integrity.json`. Existing source indexes are preserved. Temporary local OCIR authentication uses a signed token and ignored0600 files, not a newly generated long-lived auth token; no signing key/token was copied to a worker.

Infrastructure acceptance (2026-12-27): the owner authorized expansion only within the existing100GiB boot disk. Precheck verified `/dev/sda`, its LVM partition, `/dev/mapper/ocivolume-root`, XFS and20GiB free. Oracle `oci-growfs` extended the partition and LV but waited on udev in the maintenance container IPC namespace; that exact maintenance process was stopped, and Oracle's supported `xfs_growfs /` step completed through a transient host-systemd task. Kubelet restarted successfully. The physical disk remains100GiB, with no new storage for expansion. Root capacity is88,944,410,624 bytes and the post-test sample has76,282,191,872 bytes free; node allocatable CPU7803m, memory29038212Ki and ephemeral storage80049969430 bytes. Device layouts, service journal and readback are preserved in ignored evidence.

**M5.2 runtime gate PASS:** private API/TLS access, node Ready, cluster DNS, ClusterIP service traffic, all four core private OCIR pulls, CSI provisioning and retained-data readback after Pod recreation passed. The50GB/10VPU CSI volume is separate from boot expansion and uses the approved600GB CSI allowance (about$2.125/month before discounts). Test PVC UID `3393f706-5731-43c8-9073-54b8c8459da6` and volume identity survived recreation; independent marker SHA-256 is `138dd8f2beb5f11b2cdbda291b37a4f8d678916a65b3779f5f1bcd29d0a250c5`. Test Pods, Jobs, Service, policies and temporary pull Secret were removed; the PVC/data remain retained. Actual node sample after qualification:40.7m CPU and1.24GiB working set. No original PVC or workload was restarted.

Oracle does not support Calico beside OKE Flannel. The approved upstream kube-routerv2.12.1 firewall-only mode instead leaves CNI, routing and kube-proxy disabled in that controller. Its exact index `sha256:42e2ba1d1b112c472d7762086967a03c8cb64491ca5fcaa84611d6599d3bd23b` has0 CRITICAL/38 unique HIGH finding IDs; the owner approved that specific development set through2027-01-21 after current KEV review found no matches. Host privilege remains a documented risk. `infra/oke/network-policy.yaml` pins the digest, bounds resources at250m/256Mi, mounts no CNI configuration path and grants only read-only Kubernetes RBAC. Real tests proved initial reachability, permitted ingress, rejected ingress and blocked egress while DNS remained functional. This is measured upstream compatibility on OKE, not an Oracle Calico support claim. The existing validator accepts the scoped development record and rejects it in production mode.

Reproduce qualification only on the new OKE context: apply `infra/oke/storage.yaml`, generate a short-lived OCIR pull credential with the managed worker's existing instance-principal/read-repository identity, create `ocir-worker-pull` in `liquiditygraph-m5-check`, then apply `infra/oke/qualification.yaml`. It contains version-only smoke Jobs, a fsynced persistent marker and two bounded nonroot test clients. Establish both clients' initial service/API connectivity before applying `infra/oke/qualification-network.yaml`; afterward only the allowed client reaches the marker, while the denied client can resolve DNS but cannot connect to the service or API. Recreate only `m5-storage-server`, keeping the PVC, then read the same marker from the independent allowed client. Preserve evidence before removing disposable resources. Short-lived pull credentials must be refreshed before later deployments/cache misses; no automatic refresh controller or long-lived credential has been introduced. The owner signing key was never sent to the worker or Kubernetes. Infrastructure acceptance scripts/results and credentials remain ignored under `.build/m5`.


Core registry identities (all are OCI indexes; child/config/layer and attestation identities are recorded in ignored integrity evidence):

| Repository under `ord.ocir.io/axn1bzjvniqc/liquiditygraph/` | Verified digest |
|---|---|
| inference | `sha256:07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323` |
| kafka | `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` |
| flink | `sha256:5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68` |
| redis | `sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` |

For subsequent copies, verify the repository exists in the intended compartment before any push: OCIR can auto-create a missing repository in tenancy root. Use an unused destination tag and an OCI-native tool (`oras cp --include-referrers SOURCE@sha256:DIGEST DESTINATION:UNUSED_TAG` with protected registry configuration); compare source/destination indexes and children, then independently download/hash configurations and layers. Never copy a platform subset or rewrite media types. Check for tag existence immediately before copying; this is an operational check, not server-enforced immutability or a concurrency lock. Production security qualification remains separate. Future `infra/oci` plans must preserve `oke_api_cidr = "10.72.2.0/24"` in ignored operator variables; its default is null for non-OKE environments.

The worker began billing at2026-12-27T01:37:48.807Z; review the48h overlap assumption by2026-12-29T01:37:48.807Z. No original VM stop or cutover is authorized. Original K3s releases remain1/10, core streaming Pods Running and protected PVC UIDs unchanged. Existing Grafana historical terminated-Pod accumulation was observed read-only; no cleanup or Helm reconciliation was attempted. Both computes running throughout the window still exceed the approved spending target.


PR#4 was merged at `7dc57a818504385f0a7adde3dffc85df4e6cdf4b`; hosted main CI passed. Migration work is local on `feature/oke-migration`. The accepted K3s deployment remains the live platform; **no OKE resources have been provisioned and no images have been published to OCIR**.

`infra/oke` is a separate pinned Terraform module/state. It reuses the existing VCN and proposes a child compartment for worker/CSI isolation, private API and worker subnets, NAT/service routing, one Basic OKE cluster atv1.35.10, one AMD64 E5.Flex managed worker (4OCPU/8vCPU,32GB,100GB boot), restricted worker IAM and four initial private immutable repositories. Additional component repositories require a later reviewed plan. `storage.yaml` defines a non-default retained OCI CSI storage class, not an applied storage configuration. Basic is selected because its control plane is free; Enhanced is$0.10/hour and is unnecessary for the initial managed-node plan. Basic lacks workload identity: do not assume GitHub OIDC, Docker instance-principal helpers or native kubelet pull authentication are interchangeable. Use only verified supported credentials; the documented OCIR pull-Secret fallback must remain narrowly scoped and outside Git.

Two saved plans are ready for explicit owner review, **not authorized for apply**:

| Plan | Exact scope | SHA-256 |
|---|---|---|
| `.build/m5/oke.tfplan` |16 creates,0 updates,0 destroys | `d966c33c91ec413c1d8c4fcd69b7569a1f55cd3a361adc53b79a420beaf0fad2` |
| `.build/m5/bastion-access.tfplan` |0 creates,1 existing security-list update,0 destroys; TCP6443 egress only to10.72.2.0/24; public ingress unchanged | `2f02ff2f1e9258caa58d96b272d3b42e97740c9678e60812286a05ccd89a4ed8` |

Before any separately approved apply, recheck these hashes, source revision, existing state/inventory, quota/capacity and budget. Apply only the approved saved plan from its corresponding directory. If stale, denied or capacity unavailable, stop; do not silently regenerate, resize or select another region. Plans/variables are ignored and mode0600. The new state must remain separate from `infra/oci`; never import old K3s PVCs as OKE volumes. A deliberate teardown also requires review of the new cluster's `prevent_destroy` and compartment deletion guard before generating a destroy plan.

Owner-confirmed remaining trial credit is$295.79, promotional use$4.21, total reported cost$4.30; expiry remainsJanuary23,2027. Conservative list-price estimate throughJanuary21: **$157.76 total**, including48h compute overlap, retained old storage,100GB new boot, a later600GB CSI allowance and20GB registry storage. These later CSI allocations are not created by the Terraform plan. Both computes left running until teardown would instead reach about**$259.33**, above the$225 ceiling. A cutover/stop decision within the48h target is an assumption, not an authorization to retire K3s. Review progress and cost before that window; if acceptance is delayed, obtain an explicit budget-safe pause decision. Alerts are not caps. Estimate leaves about$67.24 below the spending ceiling; variable requests/transfer/tax/other resource use remain to be monitored. CSI rounds small claims up to50GB; do not budget original1–5GiB K3s PVC requests as their OKE billable sizes.

After approval: qualify the new private cluster/CSI/pulls first; then copy exact OCI manifests and layers, prove registry identities, adapt Helm/profiles and test each runtime path. Private API access is planned through the existing trusted SSH host and a local SOCKS tunnel, preserving TLS validation and keeping credentials local. Flannel alone does not enforce policies; the separately approved firewall-only controller and real policy tests now pass. Preserve that separation during later application deployment. Do not migrate raw live Kafka/Redis/Flink files. Define consistent service exports/backups and completed checkpoint metadata, restore only into new volumes, and verify offsets, model/data identities and recovery. Exact Flink state portability and cross-service consistency remain unqualified; no live savepoint or original workload stop is authorized by this readiness step. Preserve the original platform until explicit cutover acceptance.

Official references: [OKE Basic/Enhanced](https://docs.oracle.com/en-us/iaas/Content/ContEng/Concepts/contengclustersnodes.htm), [private networking](https://docs.oracle.com/en-us/iaas/Content/ContEng/Concepts/contengnetworkconfig.htm), [OCI CSI volumes and50GB minimum](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contengcreatingpersistentvolumeclaim_topic-Provisioning_PVCs_on_BV.htm), [OCIR pull authentication](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contengpullingimagesfromocir.htm), [official USD price API](https://apexapps.oracle.com/pls/apex/cetools/api/v1/products/?currencyCode=USD), [budget child-compartment coverage](https://docs.oracle.com/en-us/iaas/Content/Billing/Concepts/budgetsoverview.htm). Evidence, Graphify output, price/quota inventories and cost assumptions are under ignored `.build/m5/`. Full application tests are deferred to the M5 final integration boundary; unchanged accepted-source verification is reused.

### OKE candidate streaming deployment (not cutover)

M5.2 infrastructure acceptance is committed as `91e467b07138e841612c4f7543191c82014f8c0c`. The separately approved7-repository plan applied successfully (SHA-256 `fc3044489c892936f6033271fcb4669d5d18215d14199b49f346c2feeeae8cc4`); all copied observability/policy graphs and the accepted materializer image were independently read and hashed. Source/destination identities, platform children, configurations and layers are retained in ignored `.build/m5/additional-registry-integrity.json`. Image exceptions remain digest-specific development approvals, not production qualification.

`charts/liquiditygraph/values-oke.yaml` is exclusively for a new OKE release. It preserves separate qualified inference/materializer images, uses configurable private pull Secrets, retained50Gi RWO CSI claims, and disables the unqualified optional Flink metrics reporter. Existing chart defaults remain compatible with previous profiles; do not apply this overlay to the frozen K3s release. Supply one explicit simulation ID and create existing-contract Redis server/client Secrets privately; both clients must match that ID and retain600-second retention. Refresh worker-instance-principal pull credentials before an expired credential/cache miss; no automatic refresh is implemented.

Candidate OKE releases are `liquiditygraph` revision3 and `lg-observability` revision2. A fresh five-transaction run plus one watermark record produced five Redis feature snapshots; five online requests returned HTTP200 and exactly matched independent bundled-model probabilities. Model SHA-256 remained `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`; request latencies were2.60–47.10ms in this bounded educational check. Tempo trace `3668de9da8fc44a899b2b259d0a4f791` contains five verified server spans and five prediction children; five structured Loki records match their trace, active server span and response request IDs. Prometheus reports five predictions and three intended targets UP (inference/materializer/cAdvisor). These are new-cluster candidate results, not proof of historic Kafka offsets, checkpoint restoration or complete workload-profile migration.

Two actual candidate failures and corrections are preserved. Kafka rejected ext4 `lost+found` at a CSI filesystem root: the stopped candidate's initialized KRaft files were atomically moved within its same PVC to `broker/`, preserving the `meta.properties` checksum; the OKE overlay now selects that subdirectory, with path validation. No old Kafka files were touched or removed. Grafana's accepted slim image attempted automatic external plugin downloads and exceeded256Mi scratch. Only the OKE chart generation path disables automatic plugin installation/admin; this prevents the reproduced eviction/download behavior without changing the image or frozen K3s release. Required external dashboard/data-source plugin qualification remains outstanding, so populated Grafana dashboards are not accepted on OKE. The registry-aware observability chart generator takes `--images` (protected JSON component-to-digest mapping) and `--pull-secret`; existing non-OKE generation is unchanged.

Focused migration checks:28 Helm, observability and infrastructure tests pass; Ruff, formatting and `git diff --check` pass. No application code/dependency/image was rebuilt and no unrelated full suite was repeated. Evidence is ignored under `.build/m5/{candidate-online-acceptance.json,candidate-trace-log-acceptance.json,candidate-observability.json,kafka-layout-move-result.json,oke-final-focused-tests.log}`. Original K3s release revisions1/10, protected PVCs, MLflow artifacts and800 dataset objects remain preserved. Cutover/old-VM retirement is still unauthorized; consistent persistent-state migration, authenticated gateway acceptance, remaining workload profiles, GitOps and final full-suite gates remain open.

OKE Grafana acceptance completed with only the official Prometheus datasource plugin13.3.2. AMD64 ZIP SHA-256 `e4a7abf4b3a6fc56bfae0dce56868941555b7107376ac516644d45df6aa5e60f` matches the official catalog; the new artifact scan reports0 HIGH/CRITICAL. Grafana verified its signature as valid and served an authenticated dashboard plus a live Prometheus prediction query. `infra/oke/install_grafana_plugin.py` verifies size, expansion bounds, paths and checksum before writing; its existing qualified application init image mounts the resulting plugin read-only. Automatic bulk plugin installation remains disabled. Reproduce OKE chart generation with the existing `--images`/`--pull-secret` options and `--grafana-plugin-image` set to the qualified OCIR inference digest; no image rebuild is needed. Evidence: `.build/m5/grafana-qualified-plugin-acceptance.json`, plugin catalog, SBOM and scan.

Owner direction for remaining migration: preserve historical K3s state/evidence and use fresh deterministic synthetic OKE runs; migrating every historical Kafka message/Redis snapshot is no longer required. This does not authorize old-platform destruction or claim old checkpoint restoration. The additional-spending target is$50; no further compute is planned. The existing48h overlap review remains mandatory, and retained volumes/registry remain billable. Subsequent MinIO/full KFP qualification remains subject to the existing license and security gates.
