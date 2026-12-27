# LiquidityGraph

LiquidityGraph is an educational financial risk and MLOps platform. Deterministic synthetic transactions, public observations and simulated exposures carry distinct provenance. Synthetic model scores demonstrate software behavior and make no production financial validity claim.

- [Course matrix and unresolved requirements](docs/ROADMAP.md)
- [Current OCI architecture and historical qualification evidence](docs/ARCHITECTURE.md)


## Final acceptance and publication status

**M5.4 PASS for the implemented portfolio scope; full course compliance remains PARTIAL. M5.3 is frozen DEFERRED.** The single consolidated report is `.build/m5/final-acceptance.json`; sensitive/raw evidence remains ignored and must be retained securely.

| Classification | Accepted scope or limitation |
|---|---|
| PASS | Streaming/anomaly, bounded Airflow/Spark/Delta/Trino, DVC/MLflow/Hera, FastAPI/KServe/private authentication, observability/drift, best-effort Eventing, OKE/OCIR/CI/manual Argo promotion and retained data |
| PARTIAL | Trino catalog persistence, FastAPI HPA migration to OKE, full100GiB processing and complete financial/course submission validation |
| DEFERRED | Full KFP, genuine MinIO, explicitly GCP-specific cloud acceptance, original Helm reconciliation and cloud cutover/retirement |

At M5.4 acceptance, bounded checks found OKE Ready, all active Pods healthy,7 PVCs Bound, workload limits5.75vCPU/23.75GiB, node working set6.08GiB and62.23GiB free disk. Inference was Synced/Healthy and five reference vectors matched. Trino required its existing metadata registration replay, then returned `[10000,10000,503736]`; this does not establish catalog persistence. Private NGINX rejected unauthenticated access with401. Dataset inventory/checksums remained800 objects/107,374,182,613 bytes. The M5.4 Usage API sample was$6.782524; the last owner-confirmed promotional balance was$295.79. The$157.76 forecast assumes48h compute overlap; keeping both computes through January21 projects$259.33 and exceeds the$225 ceiling. Any pause/cutover/teardown requires owner authorization.

M5.5 demo/publication preparation uses the existing procedure below, accepted run evidence and explicit limitations. The migration branch may be reviewed; merge, release tagging, repository visibility changes and cloud retirement remain separate owner decisions. No full KFP or MinIO acceptance is claimed.

Final release preparation (2026-12-27): merged `main` is `a4b2a3a1fcc0f23afbe33ee6ad8da9322be68ca9`; [post-merge CI](https://github.com/nhatminh06/liquiditygraph/actions/runs/52135744105) passed qualification, with image-release jobs skipped. A private unpublished `v1.0.0` GitHub draft uses the existing notes below and that exact target; no Git tag exists yet. Current release-preparation evidence, verified access commands, exact M5.6 inventory and archive/checksums are under ignored `.build/release-v1.0.0/`. Latest Usage API rollup: $9.850452 total / $2.709149 OKE, subject to reporting lag; Console credits need owner refresh. No publishing, compute stop or deletion was performed. Historical “merge not authorized” notes below describe the earlier preparation boundary; the owner subsequently merged it.

## v1.0.1 model retrieval improvement

**Hosted build acceptance PASS.** The v1.0.1 release authorization fix is prepared on `fix/v1.0.1-main-release-authorization` from merged `main`, retaining the OCI artifact-storage commit `f7ee881` and all intervening history. Owner-published v1.0.0 remains unchanged at `a4b2a3a1fcc0f23afbe33ee6ad8da9322be68ca9`; the draft/preparation notes below are historical.

The OKE registry does not contain the old local-registry `liquiditygraph-logistic` entry. The owner explicitly approved source `liquiditygraph-hera-lg-hera-oke-m5` version1/run `d5f765b8c72e4ceea4b89976c41513de` for this build trial. Its model bytes match the qualified champion. `.github/release-model-v1.0.1.json` pins that exact source, artifact URI, model/metadata checksums, ordered-feature schema hash, physical DVC file identity, separate logical dataset hash and threshold0.2. The serving identity remains `liquiditygraph-logistic` version1; packaged `source_registry` records the actual OKE identity rather than relabeling its registry history.

The owner-controlled live MLflow retrieval produced the exact bundle committed at `artifacts/release/liquiditygraph-logistic-v1.0.1/`. The model SHA-256 is `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`; source is registry `liquiditygraph-hera-lg-hera-oke-m5` version1/run `d5f765b8c72e4ceea4b89976c41513de`, while the serving identity remains `liquiditygraph-logistic` version1. The bundle metadata SHA-256 is `2f2e8eb32e26e5782fc287ba8195279483114aaf7144cd320baf229a1f15b7a1`.

`liquiditygraph.bundle --approval` performs bounded GET-only retrieval through an existing credential-free loopback forward, disables proxies/redirects, checks registration before and after download, and verifies schema/lineage/threshold/checksums before unpickling. The GitHub-hosted release job runs the same identity/checksum/schema/lineage/threshold checks against the owner-prepared bundle before staging it for Docker. No MLflow endpoint or credential is sent to GitHub Actions, and only the three verified model files enter the image context.

Owner-only manual dispatch, first-attempt/exact-commit/workflow-SHA guards, the `approved-release` Environment, pinned images/dependencies, Trivy, CycloneDX SBOM, prediction checks and unused immutable OCIR tag verification remain. Release jobs now run only from `main`; manual dispatch skips the separate qualification image so the release job builds once. `publish_image` defaults to false. With explicit owner approval, this PR changes the exact qualified model approval to `authorization: release`; publication still requires both Environment commit variables to equal the merged `main` SHA and an owner manual dispatch with `publish_image=true`.

The one local trial at implementation commit `862982e089aede101240729a6786a8a07df68cb0` built `liquiditygraph-inference:v101-mlflow-trial-862982e089ae`, image ID `sha256:02a0d07f7d6b843781cb824c35f1c2d98f3255941aa6e437c33389a5030b6c2f` (539,295,237 logical bytes). Actual packaged files matched the live download; Trivy0.77.0 with a still-current cached DB returned0 HIGH/0 CRITICAL, SBOM87 components, and five-vector probability/label plus runtime schema/lineage/threshold checks passed. Build steps were capped2GiB/no swap/1CPU; the hardened smoke container1GiB/1CPU. The owner-authorized kind pause was restored:17 Ready Pods and all3 local PVC UIDs preserved, unchanged8GiB cap. An initial startup API check transiently returned Forbidden; read-only retry passed without RBAC changes. No build/scan/smoke was repeated. Local CI235 passed/7 skips,86.33% coverage; focused tests36 passed.

The hosted release job uses GitHub-hosted Ubuntu, reusing the successful v1.0.0 build/scan/SBOM/parity pipeline. The prior guarded build-only dispatch was:

The build-only hosted acceptance passed in [Actions run 52149220989](https://github.com/nhatminh06/liquiditygraph/actions/runs/52149220989) at commit `a9ce3f8caaa3a43b3db374191c6912c46c84576e`. Qualification and exact owner authorization passed; the job staged the approved bundle, built the AMD64 image, passed Trivy with0 HIGH/0 CRITICAL, retained CycloneDX1.7 SBOM with87 components, and passed hardened inference parity for the five approved vectors. The publish step was skipped. The first dispatch was blocked before the release job because the environment allowlist did not include this branch; only `improvement/v1.0.1-mlflow-release` was added alongside the existing `feature/oke-migration` entry, then the single release build passed. No new OCI compute, MLflow access route, image publication, registry mutation or OKE promotion occurred. The post-run preservation check passed for the champion, registry history, all seven Bound PVCs,800 dataset objects,8 MLflow artifact objects and v1.0.0.

```bash
gh workflow run ci.yml --ref improvement/v1.0.1-mlflow-release \
  -f approved_commit=a9ce3f8caaa3a43b3db374191c6912c46c84576e \
  -f approved_model_name=liquiditygraph-hera-lg-hera-oke-m5 \
  -f approved_model_version=1 -f publish_image=false
```

After this PR is merged and its post-merge CI passes, the owner must set both `approved-release` Environment variables to that exact full `main` SHA:

```bash
read -r -p 'Paste the full main SHA from successful post-merge CI: ' MAIN_SHA
[[ "$MAIN_SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
gh variable set APPROVED_RELEASE_COMMIT --env approved-release --body "$MAIN_SHA"
gh variable set APPROVED_PUBLICATION_COMMIT --env approved-release --body "$MAIN_SHA"
```

In Environment deployment branch rules, allow only `main` for `approved-release`. Then the owner may dispatch the workflow from `main` with the exact SHA and `publish_image=true`:

```bash
gh workflow run ci.yml --ref main \\
  -f approved_commit="$MAIN_SHA" \\
  -f approved_model_name=liquiditygraph-hera-lg-hera-oke-m5 \\
  -f approved_model_version=1 -f publish_image=true
```

The workflow rejects non-owner dispatches, reruns, non-main refs, SHA/workflow-SHA mismatches, and publication while the manifest is not release-authorized or `APPROVED_PUBLICATION_COMMIT` does not match. This PR does not dispatch publication, modify v1.0.0 or promote the deployed champion. Argo CD promotion remains a separate owner-authorized action after the immutable OCIR digest is verified.

## Draft v1.0.0 release notes

**LiquidityGraph v1.0.0 is a private educational portfolio release candidate.** It demonstrates deterministic synthetic streaming and bounded batch processing on OCI, DVC/MLflow/Hera training, private FastAPI/KServe serving, observability, best-effort Knative Eventing, immutable OCIR publication and manually approved Argo CD promotion.

The private transaction store contains100GiB. Accepted Spark/Delta/Trino runs processed a1,091,693-record subset and a separate10,000-record OKE pilot. The DVC training set contains7,200 rows. These sizes and counts are not interchangeable. Model metrics describe synthetic validation, not production financial performance.

Known limits: full Kubeflow Pipelines and MinIO are deferred; GCP-specific requirements are not met by OCI; the complete100GiB store has not been Spark-processed; OKE FastAPI HPA and Trino catalog durability remain partial; Eventing is best-effort; original K3s cutover is deferred. Third-party exceptions are educational, digest-specific and not production qualification. No release tag has been created.

## Verified scope

| Path | Actual acceptance | Boundary |
|---|---|---|
| Streaming | Kafka → Flink windows → Kafka features → Redis → FastAPI; independent feature/prediction parity, fresh anomaly decisions and restart recovery | Protected persistent services; no exactly-once claim |
| Batch | Actual Airflow scheduler DAG → Spark4.1.4 / Delta4.3.0 → Trino484; independent counts, schema and integer-cent totals | Prior 1,091,693-row qualification plus a fresh 10,000-row OKE pilot; no full-dataset processing claim |
| Training | Hera7.2.0 / Argo4.1.8 DAG: preprocessing → training → evaluation → private MLflow registration | Standalone Hera PASS; Kubeflow compliance unresolved |
| Serving | Private KServe prediction parity, automatic scale-to-zero and8.22-second cold start; qualified model bundle | Custom application serving contract; no automatic model promotion |
| Observability and authentication | Prometheus targets/queries, Grafana data, searchable Loki logs, Tempo traces and trace/log correlation; NGINX401/authorized200; HPA and Evidently qualification | Kafka Exporter, Flink reporter metrics and advanced cross-service traces deferred |
| Eventing | OKE private KServe prediction → Knative InMemoryChannel → receiver; event ID and payload hash matched | Best-effort delivery, not durable/exactly-once; one OKE CloudEvent, not the complete streaming pipeline |

Keep these three data quantities separate:

| Dataset | Physical size / records | What was verified |
|---|---|---|
| Stored synthetic transactions | **107,374,182,613 bytes**,800 OCI objects,436,677,643 records |100GiB generation, object inventory/checksums and independent sample readback |
| Processed batch subset | **268,435,719 bytes**,**1,091,693 unique records** | Spark/Delta and Trino counts/totals/schema matched independent JSONL references |
| Fresh OKE batch pilot | **2,657,345 bytes**,**10,000 unique records** | Airflow-ordered Spark/Delta write and Trino query matched independent counts and integer-cent totals |
| DVC training dataset | **7,200 rows**;1,200 validation rows | Exact DVC SHA-256, deterministic training, stored metrics/model artifact and lineage |

The independent MLflow artifact readback for workflow `lg-hera-20261226-r3` verified86,913 model bytes with SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`. Registry model `liquiditygraph-hera-lg-hera-20261226-r3` version1 belongs to run `fdcf808621f044948fea2bc5423c7572`. Synthetic validation F1 was0.8732782369146006. Registration creates a candidate and does not replace the deployed model.

## MLflow artifact storage — Module III follow-up

**PASS for OCI artifact storage (2026-12-27); GCP-specific wording remains unresolved.** MLflow3.19.0 proxies artifacts through OCI's S3-compatible API into the isolated private bucket `liquiditygraph-mlflow-artifacts-dev`, prefix `mlflow/`. The separate100GiB dataset bucket is unchanged. SQLite metadata stays at `/data/mlflow.db` on retained `lg-registry/mlflow-data`; its pre-change backup is `/data/backups/before-oci-s3.db`. Four historical artifact files remain unchanged at `/data/artifacts` and were independently verified in S3 at identical relative keys before switching the destination. Existing registry URIs still resolve after restart.

Dedicated IAM user/group/policy: `liquiditygraph-mlflow-artifacts`. Access permits object listing only in that bucket and read/create/overwrite only under `mlflow/*`, with no delete, bucket-management or tenancy-wide grant. Actual credential tests denied dataset listing, outside-prefix writes and deletion. Unrelated user credential capabilities are disabled. The Customer Secret Key is stored only in namespace Secret `lg-registry/mlflow-oci-s3`; manifests contain references, never values. `infra/oke/mlflow.yaml` configures verified HTTPS, path-style addressing and egress limited to cluster DNS plus three resolved OCI endpoint addresses. Refresh those `/32` rules from verified DNS if Oracle changes them.

Existing four-stage workflow `lg-hera-oci-s3-20261227` succeeded in a fresh directory on the existing training PVC, registering `liquiditygraph-hera-lg-hera-oci-s3-20261227` version1/run `91064678625842f18135ef3e4ee22d75`. Proxy and independent OCI-native downloads matched model SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`; five reference vectors matched the champion's probabilities and labels. A new-Pod MLflow restart retrieved identical new and historical artifacts. Seven PVC identities,800 dataset objects/107,374,182,613 bytes, original registry entry and serving champion digest remain unchanged. Batch is restored; Trino catalog durability remains partial.

The isolated artifact bucket contains8 objects/207,386 bytes. Nine focused tests passed; local CI (`make check`) passed212 tests/7 skips at86.11% coverage plus lint/format. Hosted CI was not dispatched because it unconditionally rebuilds/scans the unrelated inference image. Latest Usage API rollup:$9.850452 total/$2.709149 OKE, subject to lag; Console credits not refreshed. Existing `.build/m5/final-acceptance.json` records the scoped PASS and evidence hashes; current evidence/manual resource identities are under ignored `.build/mlflow-oci-authorized/`. Credentials were checked absent from tracked/task evidence and were not archived. No compute, PVC or image was provisioned/rebuilt; KFP/MinIO/GCP-specific criteria remain unchanged.

For reproduction, create the dedicated identity/private bucket with the architecture's exact object-only policy, transfer its key directly into the namespace Secret, preserve SQLite, and independently verify historical files at matching S3 keys before applying `infra/oke/mlflow.yaml`. Reuse the qualified workflow with a fresh test directory/name. A clone contains no credentials, registry state or approvals. Never roll the destination back to local storage without first copying/verifying newer S3-only artifacts into matching local paths.

### M5.6 credential revocation — not executed

After separately authorized retirement, freeze artifact writes, export/verify all required S3 artifacts and registry metadata, and scale MLflow down. Customer Secret Keys do not expire automatically: target revocation remains January21. Run this Python with the existing OCI CLI interpreter `/home/pnmynh/.local/share/uv/tools/oci-cli/bin/python`. It revokes only the dedicated user's named MLflow key without printing either key component:

```python
import oci

cfg = oci.config.from_file()
iam = oci.identity.IdentityClient(cfg)
users = oci.pagination.list_call_get_all_results(
    iam.list_users,
    compartment_id=cfg["tenancy"],
    name="liquiditygraph-mlflow-artifacts",
).data
assert len(users) == 1, "Expected one dedicated MLflow user"
keys = [
    k
    for k in iam.list_customer_secret_keys(user_id=users[0].id).data
    if k.display_name == "mlflow-artifacts"
]
assert len(keys) == 1, "Inspect missing or ambiguous key metadata"
for key in keys:
    iam.delete_customer_secret_key(
        user_id=users[0].id,
        customer_secret_key_id=key.id,
    )
assert not any(
    k.display_name == "mlflow-artifacts"
    for k in iam.list_customer_secret_keys(user_id=users[0].id).data
)
print("Dedicated MLflow customer key revoked")
```

Then remove its namespace Secret, while MLflow remains stopped:

```bash
kubectl --kubeconfig .build/m5/oke.kubeconfig -n lg-registry delete secret mlflow-oci-s3
```

Artifact access fails after revocation until another authorized key is configured; OCI propagation may lag. Remove the dedicated policy/membership/group/user only under reviewed M5.6 scope. Retain/delete the isolated bucket separately after verified export. These manually created IAM/bucket resources supplement Terraform inventory and will not be removed by existing Terraform destroy plans. Dataset storage and unrelated identities remain excluded. No revocation or teardown was executed.

## Development and verification

Use the locked Python3.14 environment: `uv sync --locked --all-groups`, then `make check`. Coverage must remain at least81%. `make helm-schema` and `make argocd-schema` validate offline deployment contracts. `make notebooks` is a separate fresh-kernel demonstration; it is not required for routine publication edits. Application images and third-party runtimes require their existing security/qualification gates before promotion.

Local host limits remain8GiB aggregate containers,40GiB project storage and30GiB free disk target. Existing kind workloads are protected. Never deploy the full cloud stack locally. GCP Terraform remains under `infra` and must not be removed or applied as part of OCI publication.

## OCI access and sequential profiles

The original K3s host address, SSH identity and trusted host key are operator-only connection details. Keep them in the approved local SSH configuration, not public-facing material. Preserve strict host verification. Legacy K3s operations use remote `sudo k3s kubectl`; OKE operations use the explicit `.build/m5/oke.kubeconfig` context and never the local current context. Original Helm releases remain `liquiditygraph` revision1 and `lg-observability` revision10. Full application Helm reconciliation is deferred after failed upgrades; do not retry upgrades or replace StatefulSets during demonstrations.

The attached data volume is mounted at `/srv/liquiditygraph/data`; the private Object Storage bucket name is operator-provided. OCI limits are6vCPU/24GiB aggregate workload limits and30GiB minimum free disk. `scripts/oci_workload_profile.py` is the legacy K3s-only switcher; its hostname and cluster checks exclude OKE. OKE operations require `.build/m5/oke.kubeconfig`. OKE profile transitions currently use explicit scaling of Flink JM/TM/materializer, Trino and the Hera controller; KServe predictor replicas remain Knative-autoscaler-owned.

```bash
: "${OCI_K3S_SSH_TARGET:?set the owner-approved user@host from local SSH configuration}"
ssh -F /dev/null -i ~/.ssh/id_ed25519 -o BatchMode=yes -o StrictHostKeyChecking=yes \
  "$OCI_K3S_SSH_TARGET" python3 - batch < scripts/oci_workload_profile.py
```

| Selection | Independent components | Persistent base |
|---|---|---|
| `streaming` | Trino, serving and training controllers suspended | Kafka/Flink/Redis/inference/materializer, observability, MLflow and Eventing retained |
| `batch` | Trino restored; finite Airflow/Spark stages execute sequentially | Same base and all data retained |
| `serving` | KServe, cert-manager, Knative Serving and Kourier resumed; Trino suspended | Same base; model bundle unchanged |
| `training` | Approved namespace-only Argo controller resumed; one task at a time | Same base; DVC/model artifacts preserved |

The legacy helper refuses leaving training while a workflow is Pending or Running. For OKE, verify there is no active Workflow before changing replicas. The current OKE selection is batch plus GitOps: Trino 1/1 Ready, Argo Core 3/3 Ready, Flink JM/TM and materializer 0, Hera controller 0. Trino's `oke-batch-data` PVC remained Bound with UID `67a281f2-f221-4405-8086-cc9c15dbc2ce`. The headless overlay under `infra/oke/argocd-core` pins Argo and Redis by digest and keeps Services ClusterIP. Apply `infra/oke/argocd-core/smoke-access.yaml` separately from the overlay because it spans the Argo and isolated smoke namespaces; then apply the pinned core overlay. A restricted AppProject permits only the private LiquidityGraph repository, the dedicated smoke namespace and ConfigMaps. The controller has read-only cluster Application discovery; its target cluster credential is scoped to the smoke namespace. A pinned commit synced Healthy, manual drift self-healed, and revision A → B → A restored the original ConfigMap. OKE has no automated profile switcher yet. No profile transition deletes a PVC or dataset object.

## Reproduce deployments without replacing accepted releases

Source definitions and exact immutable image references are under `infra/oci`. Existing runtime evidence and operator inputs under ignored `.build` must be securely retained or transferred to another authorized operator; a fresh clone alone does not reproduce saved plans, model bundles, patched runtime staging contexts or approvals. Review image exception expiry before any new execution. Do not rerun Terraform apply to demonstrate the platform.

1. **Streaming:** use the recorded qualified images and simulation configuration from `.build/oci-m3/values.yaml` and later fresh-anomaly evidence. Coordinate producer, running Flink state and Redis clients under one simulation identity. `scripts/oci_anomaly.py` and `oci_anomaly_eventing.py` contain bounded acceptance adapters. Do not repeat one-shot Jobs or modify Flink merely to demonstrate existing results.
2. **Observability:** `infra/oci/build_observability_chart.py` renders the separate observability chart from monitoring, logging/tracing and auth definitions. Secret names are references; credentials remain external. Existing release10 is accepted. No application chart upgrade is needed to query it.
3. **Batch:** `scripts/oci_batch_configmaps.py --reference .build/final-five/batch-input/two-partition-reference.json` prepares script/reference ConfigMaps. The two input partitions must already be staged and checksum-verified under `/srv/liquiditygraph/data/batch-final-five/input`. `infra/oci/airflow-cloud-batch.yaml`, `spark-batch.yaml`, `trino-delta.yaml` and `batch-network.yaml` reproduce the accepted independent profile. Fresh executions need new Job and Delta output identities; the accepted finite workflow refuses to overwrite an existing table. Preserve the accepted image aliases in OCI containerd. Earlier Airflow dataset and independent Delta manifests remain useful provenance and regression fixtures.
4. **Serving:** `scripts/oci_kserve_profile.py` renders approved saved upstream manifests. Install matching CRDs before core resources; controller-owned webhook rules can conflict on reapply, so do not force ownership. `infra/oci/kserve.yaml` and `kserve-network.yaml` define the accepted K3s service; `infra/oke/kserve.yaml` defines the private OKE InferenceService with the same qualified model digest. OKE upstream platform manifests and their identity evidence remain under the ignored `.build/m5` qualification directory.
5. **Training:** matching Argo4.1.8 CRDs come from the official namespace release manifest; `infra/oci/hera-runtime.yaml` contains the namespace controller, executor configuration, RBAC, a1GiB training PVC and private network policies. No Argo server/UI, KFP database or metadata server is installed. Stage `data/training.jsonl` on the dedicated training PVC, verify SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`, and create `hera-training-input` from `scripts/hera_training_task.py` as `task.py` and the DVC pointer as `training.jsonl.dvc`. Reuse GHCR pull access through a namespaced Secret without printing it. A new independent run must use a fresh PVC/reference in its rendered Workflow if earlier output must be retained. Author with:

```bash
UV_CACHE_DIR="$PWD/.build/uv-cache" uv tool run --from hera-workflows==7.2.0 \
  --with pyyaml==6.0.3 python scripts/hera_workflow.py UNIQUE_WORKFLOW_NAME \
  > .build/hera/workflow.yaml
```

Select training, review the generated Workflow and submit it only through the trusted OCI session. The four tasks use the existing qualified application image; registration uses the private MLflow REST/artifact API. Return to batch after verifying success.

## Private end-to-end demonstration

M5.5 is prepared for private demonstration and pull-request review. The ignored `.build/m5/m55/live-snapshot.json` was collected read-only through the explicit OKE context. It records the node, Argo application, service exposure, PVC UIDs, Prometheus scrape values, current kubelet stats, current cost rollup, and hashes of accepted Airflow, MLflow, KServe, Eventing, promotion and Grafana evidence. The capture did not restart workloads, change profiles or write application data. It found batch plus GitOps selected: inference and cAdvisor targets were up; materializer was down because it is suspended in this profile. Six failed Pods in the all-namespace view are retained terminal job records. All41 currently Running Pods had every listed container ready; all seven PVCs were Bound with protected identities unchanged. Effective declared workload limits were5.75vCPU/24,320MiB (23.75GiB), under the6/24 cap. Kubelet reported0.191CPU,6.11GiB working set and66,699,419,648 bytes free (62.13GiB), above the30GiB reserve; `kubectl top` remains unavailable.

Use the explicit OKE context for the current platform; the SSH/K3s procedure below is retained for the original accepted environment. Start with:

```bash
kubectl --kubeconfig .build/m5/oke.kubeconfig get nodes
kubectl --kubeconfig .build/m5/oke.kubeconfig -n argocd get application liquiditygraph-inference
kubectl --kubeconfig .build/m5/oke.kubeconfig get inferenceservices.serving.kserve.io -A
kubectl --kubeconfig .build/m5/oke.kubeconfig get svc -A
kubectl --kubeconfig .build/m5/oke.kubeconfig get pvc -A
```

Show `.build/m5/final-acceptance.json` as the single consolidated acceptance report. Use its evidence links for pipeline runs instead of resubmitting workloads. The current OKE batch table is `delta.batch.airflow` with10,000 records; the1,091,693-record batch is prior OCI acceptance, not the OKE pilot. Trino catalog registration may need the existing Airflow registration task after a restart; the Delta files remain retained. HPA1→2→1 was qualified on original OCI K3s and has not been migrated to FastAPI on OKE. No new release dispatch is needed to demonstrate the accepted image.


1. **Cloud and identity (2 minutes):** show the existing OCI compute/registry and OKE node. In OKE show the node Ready, Argo `liquiditygraph-inference` Synced/Healthy at its approved promotion revision, Services ClusterIP, and seven PVCs Bound. Compare PVC UIDs with the saved baseline. Show the private Object Storage inventory (800 objects,107,374,182,613 physical bytes) without downloading or regenerating the dataset.
2. **Streaming and anomaly (3 minutes):** show the accepted Kafka→Flink→Redis→inference path and fresh anomaly decision/Eventing receipt evidence. Keep the original K3s and OKE simulation identities separate. Use accepted fresh evidence instead of presenting an over-300-second Redis snapshot as live. Eventing was one best-effort in-memory delivery; do not claim durability or exactly-once.
3. **Serving and observability (3 minutes):** use private localhost forwarding only. Show NGINX unauthorized rejection and authorized prediction evidence without typing credentials into the recording. Show Grafana/Prometheus data and match one saved trace ID across Tempo and structured logs in Loki. Current Prometheus evidence has inference and cAdvisor up; materializer is intentionally down in the batch profile. HPA1→2→1 is historical K3s evidence, not OKE HPA acceptance.
4. **Batch (3 minutes):** show the successful Airflow task order, Spark/Delta output and independent Trino readback for the1,091,693-record qualification and separate10,000-record OKE pilot. A read-only SQL demonstration may query the existing table. If Trino restarted, its existing Airflow registration step may need replay; do not write a new batch or claim full100GiB processing.
5. **Training (2 minutes):** show the existing Hera workflow's preprocessing, training, evaluation and MLflow registration, the7,200-row DVC lineage, model identity, metrics and checksum. Do not resubmit. Standalone Hera is not Kubeflow Pipelines.
6. **KServe and close (2 minutes):** show the Ready private InferenceService and saved prediction parity, scale-to-zero and cold-start evidence. Do not wake a scale-to-zero predictor just for a screenshot unless the serving profile is selected and resource headroom is confirmed. Restore batch after any approved profile transition and confirm protected PVC identities.

**Screenshot plan:** capture the OCI/OCIR identity and cost view, OKE/Argo status, populated Grafana panels, successful Airflow DAG record, MLflow model/run, KServe result, and anomaly/Eventing receipt. Use the owner's private browser and loopback forwarding for Grafana/MLflow. Argo Core and the finite Airflow execution are demonstrated with CLI evidence because their web UIs are not deployed. Keep screenshots in ignored `.build/m5/m55/screenshots/` with owner-only local permissions. Never commit images containing private addresses, account identifiers, credentials, payloads or Secret details. This execution environment has no browser screenshot utility and Grafana's render request did not produce a PNG, so no screenshot is claimed as captured. Existing JSON/runtime evidence is retained for the private demo.

For an owner workstation with the approved kubeconfig/tunnel, these loopback-only commands expose no public endpoint:

```bash
kubectl --kubeconfig .build/m5/oke.kubeconfig -n liquiditygraph \
  port-forward --address=127.0.0.1 svc/oci-grafana 3000:3000
kubectl --kubeconfig .build/m5/oke.kubeconfig -n lg-registry \
  port-forward --address=127.0.0.1 svc/mlflow 5000:5000
kubectl --kubeconfig .build/m5/oke.kubeconfig -n liquiditygraph \
  port-forward --address=127.0.0.1 svc/oci-inference-auth 18091:8080
```

Open Grafana at `http://127.0.0.1:3000`, MLflow at `http://127.0.0.1:5000`, and the gateway at `http://127.0.0.1:18091`. Enter credentials interactively; do not put them in command history or screenshots. Capture only the relevant result panels and redact account/resource identifiers before any external use.

Historical acceptance evidence is indexed in the architecture/roadmap: `.build/oci-m3/`, `.build/oci-m4/`, `.build/oci-fasttrack-phase2/`, `.build/final-five/`, `.build/oci-dataset/`, `.build/final-three/` and `.build/hera/`. Do not delete those directories during publication cleanup.

## M5.6 teardown plan — not executed

Teardown is a later, separately authorized operation. Before it, refresh the OCI Usage API and Console credit balance, account for volume/registry/Object Storage charges that continue after compute stops, and confirm the January21,2027 target and January23 trial expiry against the$225 ceiling and$75 reserve. The latest read-only M5.5 Usage API rollup reported$8.960758 total and$2.243737 in the OKE compartment through a partial-day window; the last owner-confirmed promotional balance was$295.79. Usage rollups can lag and the Console balance still needs an owner refresh before teardown.

1. After owner approval, freeze new workflow dispatches and Argo promotions; confirm no Airflow, Spark, Hera or inference operation is running.
2. Securely preserve the OKE/Argo snapshot, image digest,800-object inventory and checksums, DVC/model hashes, MLflow lineage, Delta data and catalog notes, PVC identities and accepted runtime evidence. Keep `.build` material in encrypted owner-controlled storage; never copy kubeconfigs, Terraform state or credentials to Git.
3. Review an exact destroy plan from the authoritative Terraform state. Confirm every OKE, compute, network, OCIR, bucket and volume resource it would remove. Reject plans deleting the100GiB object bucket, model artifacts or protected data until separately backed up and explicitly approved.
4. After approval, stop OKE compute first if storage decisions are pending; this does not stop billing for boot/data volumes, registry storage or Object Storage. Destroy only the approved resources from the reviewed plan. Verify CSI/PVC reclaim behavior before approving storage deletion.
5. Retain or delete OCIR repositories and the private bucket only by separate owner decision after checksummed export and readback. Leave original K3s, its releases/PVCs, GCP configuration and any unapproved data untouched.

This plan does not authorize compute stop, destroy, PVC/bucket/repository deletion or a release tag. Never apply a regenerated or broader Terraform plan in place of the reviewed plan.

## Security, finances and remaining course gaps

Production image gates remain strict. Owner-approved development exceptions are specific to immutable digests and CVEs and expire no later than January21,2027. Argo4.1.8 controller and executor each have0 HIGH/1 explicitly approved CRITICAL; their approval does not cover another image. Exact scan/SBOM records and other image approvals are preserved in the evidence and architecture. A public repository does not make these images production-qualified.

`.gitignore` excludes generated data/models, local `.build` evidence, credentials, private keys, licenses, Terraform variables/plans/state and kubeconfigs. Ignore rules protect ordinary staging, not forced adds; inspect staged files and history before publication. Never commit tokens, Secret data, credentials, license contents or private runtime dumps. Keep DVC pointer files and dependency locks tracked. Terraform state is sensitive and remains external.

| Unresolved requirement | Exact boundary |
|---|---|
| Kubeflow Pipelines — DEFERRED by owner | Standalone Hera/Argo training passed but is not KFP. The KFP API digest has only its CVE-2026-37236 exception;27 HIGH findings and required supporting-image gates remain unresolved. No KFP pipeline executed. |
| Argo CD and OCI GitOps/CI publication | **M5.2-R2 release/GitOps PASS.** The exact Argo 3.6.7 digest is covered by its owner-approved development exceptions. After a short-lived OCIR refresh, the pinned Redis digest `sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` was pulled successfully and Argo Core is 3/3 Ready. A private read-only GitHub deploy key fetched commit `3a01b2905719f5b53cb7d9e1c03b6f4f9b436866`; the smoke app was Synced/Healthy, drift reconciled, and `f9859907b349d9c57009343bb30f143390610cfb` → A rollback passed. The pushed branch is hosted-CI green. The `approved-release` Environment now has the two OCIR secret names; the workflow uses the verified commit-pinned local-MLflow artifact and requires the owner-set `APPROVED_RELEASE_COMMIT`. GitHub Pro/Team cannot enforce required reviewers on this private repository. Release run52080816978 published the accepted OCIR image; actual manual Argo inference promotion is Synced/Healthy with prediction parity and preserved PVC identities. |
| Genuine MinIO — DEFERRED | AIStor license path unavailable; its image HIGH approval remains separate. OCI Object Storage is not claimed as MinIO acceptance. |
| GCP-specific requirements | GKE, GCS and Artifact Registry cloud acceptance remain unexecuted. OCI does not satisfy explicitly GCP-specific wording. Existing GCP Terraform is preserved and no GCP resources were provisioned. |
| Full-scale processing / submission |100GiB storage is accepted; full100GiB Spark/Trino processing is not. Final course video, pull request review and instructor acceptance remain submission tasks. |

Spending target remains$225 with$75 reserve from owner-confirmed$300 trial credits. The last owner-confirmed promotional balance was$295.79; the read-only Usage API recorded$6.782524 total, including$1.103209 in `liquiditygraph-oke`, at final acceptance; daily rollups can lag. Budget alerts are not hard caps. Trial expiration is January23,2027 and teardown target January21,2027. Stopped compute still incurs storage charges. Start/stop/destroy procedures remain in the architecture and Terraform module; the migration branch push is owner-authorized, while cloud shutdown, destroy, merge and release promotion still require explicit authorization.


## Publication and merge readiness

The M5.5 private pull request covers the migration branch's27 commits over remote `main`; hosted CI previously passed210 tests/8 skips at86.11% coverage. This documentation-only preparation does not change dependencies or application code, so the accepted CI run is reused. The private repo can be reviewed; the public-readiness gate is separate: the tracked architecture/roadmap and infrastructure history retain private network ranges, OCI identifiers and registry coordinates. No credential/token/private-key pattern was found by the Trivy secret scanner in the current tracked tree. Keep repository visibility private until those private identifiers receive owner review; do not treat this check as proof that Git history or forced-added files contain no secrets. `.build` runtime evidence and screenshots remain ignored.

The owner-authorized `feature/oke-migration` branch is pushed; do not merge it. Its GitOps smoke Application is pinned to commit `3a01b2905719f5b53cb7d9e1c03b6f4f9b436866` and returned to that revision after testing B and live drift. The private `approved-release` Environment now contains only `OCIR_AUTH_USERNAME` and `OCIR_AUTH_TOKEN`; GitHub Pro/Team does not support required reviewers for private-repository Environments, so the workflow enforces owner-only, first-attempt dispatch from the migration branch at an exact commit. Set Environment variable `APPROVED_RELEASE_COMMIT` to the reviewed full workflow commit SHA. Never paste or commit credential values. The hosted job stages the checksum-verified model bundle committed under `artifacts/release/liquiditygraph-logistic-v1`; no MLflow endpoint or token is required. Dispatch manually from `feature/oke-migration` with model `liquiditygraph-logistic`, version `1`, and `approved_commit` equal to `APPROVED_RELEASE_COMMIT`. Owner-dispatched release run52080816978 passed all three jobs and published the accepted OCIR image; actual Argo inference promotion and rollback passed. No merge or K3s retirement is authorized.

No source/configuration file was deleted where historical qualification or deployment references still exist. Redundant README milestone narration was consolidated here; the architecture/roadmap retain historical evidence. The bounded credential-pattern review found no private-key/common-token patterns in tracked files or the branch commit diff history, and ignore checks passed for sensitive/generated paths. This is not an exhaustive secret-detection guarantee; forced adds can bypass ignore rules. Review the exact staged diff and any future visibility change separately. Machine-readable verification and checksum evidence are retained in ignored `.build/publication/merge-readiness.json`.

## M5 OKE migration — runtime and release accepted; cutover deferred

Current status (2026-12-27): the owner approved both saved plans below. The bastion rule applied; OKE created12 managed resources, but all four repository creates failed because OCI returned `Setting isImmutable is not currently supported`. Image pushes started before that failure was confirmed and auto-created four private repositories in tenancy root. This placement deviation was corrected only after separate preparation/apply approvals: `.build/m5/registry-recovery.tfplan`, SHA-256 `1471041ef2eb891f7c6e8693e91fadea57260953fe8e9f8402924fb629be3f63`, performed0 creates/4 in-place compartment-and-tag updates/0 destroys. All four repositories are now in `liquiditygraph-oke`. Server-side tag immutability is unavailable and explicitly waived for this migration; references must use verified digests, with unused-tag checks before publication. The historical readiness proposal below is superseded by these actual results.

The Basic OKE cluster is ACTIVE and private; its worker is Ready atv1.35.10 with no public IP. Authenticated access uses isolated `.build/m5/oke.kubeconfig` and a localhost-only SOCKS tunnel through the trusted owner-managed bastion; TLS verification remains enabled. Qualified inference/Kafka/Flink/Redis indexes, platform/attestation manifests, configurations and every layer were independently pulled from OCIR and SHA-256 verified; graph details remain in ignored `.build/m5/registry-integrity.json`. Existing source indexes are preserved. Temporary local OCIR authentication uses a signed token and ignored0600 files, not a newly generated long-lived auth token; no signing key/token was copied to a worker.

Infrastructure acceptance (2026-12-27): the owner authorized expansion only within the existing100GiB boot disk. Precheck verified `/dev/sda`, its LVM partition, `/dev/mapper/ocivolume-root`, XFS and20GiB free. Oracle `oci-growfs` extended the partition and LV but waited on udev in the maintenance container IPC namespace; that exact maintenance process was stopped, and Oracle's supported `xfs_growfs /` step completed through a transient host-systemd task. Kubelet restarted successfully. The physical disk remains100GiB, with no new storage for expansion. Root capacity is88,944,410,624 bytes and the post-test sample has76,282,191,872 bytes free; node allocatable CPU7803m, memory29038212Ki and ephemeral storage80049969430 bytes. Device layouts, service journal and readback are preserved in ignored evidence.

**M5.2 runtime gate PASS:** private API/TLS access, node Ready, cluster DNS, ClusterIP service traffic, all four core private OCIR pulls, CSI provisioning and retained-data readback after Pod recreation passed. The50GB/10VPU CSI volume is separate from boot expansion and uses the approved600GB CSI allowance (about$2.125/month before discounts). Test PVC UID `3393f706-5731-43c8-9073-54b8c8459da6` and volume identity survived recreation; independent marker SHA-256 is `138dd8f2beb5f11b2cdbda291b37a4f8d678916a65b3779f5f1bcd29d0a250c5`. Test Pods, Jobs, Service, policies and temporary pull Secret were removed; the PVC/data remain retained. Actual node sample after qualification:40.7m CPU and1.24GiB working set. No original PVC or workload was restarted.

Oracle does not support Calico beside OKE Flannel. The approved upstream kube-routerv2.12.1 firewall-only mode instead leaves CNI, routing and kube-proxy disabled in that controller. Its exact index `sha256:42e2ba1d1b112c472d7762086967a03c8cb64491ca5fcaa84611d6599d3bd23b` has0 CRITICAL/38 unique HIGH finding IDs; the owner approved that specific development set through2027-01-21 after current KEV review found no matches. Host privilege remains a documented risk. `infra/oke/network-policy.yaml` pins the digest, bounds resources at250m/256Mi, mounts no CNI configuration path and grants only read-only Kubernetes RBAC. Real tests proved initial reachability, permitted ingress, rejected ingress and blocked egress while DNS remained functional. This is measured upstream compatibility on OKE, not an Oracle Calico support claim. The existing validator accepts the scoped development record and rejects it in production mode.

Reproduce qualification only on the new OKE context: apply `infra/oke/storage.yaml`, generate a short-lived OCIR pull credential with the managed worker's existing instance-principal/read-repository identity, create `ocir-worker-pull` in `liquiditygraph-m5-check`, then apply `infra/oke/qualification.yaml`. It contains version-only smoke Jobs, a fsynced persistent marker and two bounded nonroot test clients. Establish both clients' initial service/API connectivity before applying `infra/oke/qualification-network.yaml`; afterward only the allowed client reaches the marker, while the denied client can resolve DNS but cannot connect to the service or API. Recreate only `m5-storage-server`, keeping the PVC, then read the same marker from the independent allowed client. Preserve evidence before removing disposable resources. Short-lived pull credentials must be refreshed before later deployments/cache misses; no automatic refresh controller or long-lived credential has been introduced. The owner signing key was never sent to the worker or Kubernetes. Infrastructure acceptance scripts/results and credentials remain ignored under `.build/m5`.


Core registry identities (all are OCI indexes; child/config/layer and attestation identities are recorded in ignored integrity evidence):

| Private OCIR repository (region/namespace omitted from portfolio material) | Verified digest |
|---|---|
| inference | `sha256:07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323` |
| kafka | `sha256:aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb` |
| flink | `sha256:5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68` |
| redis | `sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097` |

For subsequent copies, verify the repository exists in the intended compartment before any push: OCIR can auto-create a missing repository in tenancy root. Use an unused destination tag and an OCI-native tool (`oras cp --include-referrers SOURCE@sha256:DIGEST DESTINATION:UNUSED_TAG` with protected registry configuration); compare source/destination indexes and children, then independently download/hash configurations and layers. Never copy a platform subset or rewrite media types. Check for tag existence immediately before copying; this is an operational check, not server-enforced immutability or a concurrency lock. Production security qualification remains separate. Future `infra/oci` plans must preserve the owner-supplied `oke_api_cidr` in ignored operator variables; its default is null for non-OKE environments.

The worker began billing at2026-12-27T01:37:48.807Z; review the48h overlap assumption by2026-12-29T01:37:48.807Z. No original VM stop or cutover is authorized. Original K3s releases remain1/10, core streaming Pods Running and protected PVC UIDs unchanged. Existing Grafana historical terminated-Pod accumulation was observed read-only; no cleanup or Helm reconciliation was attempted. Both computes running throughout the window still exceed the approved spending target.


PR#4 was merged at `7dc57a818504385f0a7adde3dffc85df4e6cdf4b`; hosted main CI passed. The earlier publication-preparation checkpoint preceded M5 provisioning; current OCI deployment and image-mirror state is recorded below. The authorized `feature/oke-migration` branch is pushed; no merge is authorized.

`infra/oke` is a separate pinned Terraform module/state. It reuses the existing VCN and proposes a child compartment for worker/CSI isolation, private API and worker subnets, NAT/service routing, one Basic OKE cluster atv1.35.10, one AMD64 E5.Flex managed worker (4OCPU/8vCPU,32GB,100GB boot), restricted worker IAM and four initial private OCIR repositories. OCI does not support server-side repository immutability for this tenancy; deployments pin digests and publication checks unused tags. Additional component repositories require a later reviewed plan. `storage.yaml` defines a non-default retained OCI CSI storage class, not an applied storage configuration. Basic is selected because its control plane is free; Enhanced is$0.10/hour and is unnecessary for the initial managed-node plan. Basic lacks workload identity: do not assume GitHub OIDC, Docker instance-principal helpers or native kubelet pull authentication are interchangeable. Use only verified supported credentials; the documented OCIR pull-Secret fallback must remain narrowly scoped and outside Git.

Two saved plans are ready for explicit owner review, **not authorized for apply**:

| Plan | Exact scope | SHA-256 |
|---|---|---|
| `.build/m5/oke.tfplan` |16 creates,0 updates,0 destroys | `d966c33c91ec413c1d8c4fcd69b7569a1f55cd3a361adc53b79a420beaf0fad2` |
| `.build/m5/bastion-access.tfplan` |0 creates,1 existing security-list update,0 destroys; TCP6443 egress only to the existing private API CIDR; public ingress unchanged | `2f02ff2f1e9258caa58d96b272d3b42e97740c9678e60812286a05ccd89a4ed8` |

Before any separately approved apply, recheck these hashes, source revision, existing state/inventory, quota/capacity and budget. Apply only the approved saved plan from its corresponding directory. If stale, denied or capacity unavailable, stop; do not silently regenerate, resize or select another region. Plans/variables are ignored and mode0600. The new state must remain separate from `infra/oci`; never import old K3s PVCs as OKE volumes. A deliberate teardown also requires review of the new cluster's `prevent_destroy` and compartment deletion guard before generating a destroy plan.

Owner-confirmed remaining trial credit is$295.79, promotional use$4.21, total reported cost$4.30; expiry remainsJanuary23,2027. Conservative list-price estimate throughJanuary21: **$157.76 total**, including48h compute overlap, retained old storage,100GB new boot, a later600GB CSI allowance and20GB registry storage. These later CSI allocations are not created by the Terraform plan. Both computes left running until teardown would instead reach about**$259.33**, above the$225 ceiling. A cutover/stop decision within the48h target is an assumption, not an authorization to retire K3s. Review progress and cost before that window; if acceptance is delayed, obtain an explicit budget-safe pause decision. Alerts are not caps. Estimate leaves about$67.24 below the spending ceiling; variable requests/transfer/tax/other resource use remain to be monitored. CSI rounds small claims up to50GB; do not budget original1–5GiB K3s PVC requests as their OKE billable sizes.

After approval: qualify the new private cluster/CSI/pulls first; then copy exact OCI manifests and layers, prove registry identities, adapt Helm/profiles and test each runtime path. Private API access is planned through the existing trusted SSH host and a local SOCKS tunnel, preserving TLS validation and keeping credentials local. Flannel alone does not enforce policies; the separately approved firewall-only controller and real policy tests now pass. Preserve that separation during later application deployment. Do not migrate raw live Kafka/Redis/Flink files. Define consistent service exports/backups and completed checkpoint metadata, restore only into new volumes, and verify offsets, model/data identities and recovery. Exact Flink state portability and cross-service consistency remain unqualified; no live savepoint or original workload stop is authorized by this readiness step. Preserve the original platform until explicit cutover acceptance.

Official references: [OKE Basic/Enhanced](https://docs.oracle.com/en-us/iaas/Content/ContEng/Concepts/contengclustersnodes.htm), [private networking](https://docs.oracle.com/en-us/iaas/Content/ContEng/Concepts/contengnetworkconfig.htm), [OCI CSI volumes and50GB minimum](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contengcreatingpersistentvolumeclaim_topic-Provisioning_PVCs_on_BV.htm), [OCIR pull authentication](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contengpullingimagesfromocir.htm), [official USD price API](https://apexapps.oracle.com/pls/apex/cetools/api/v1/products/?currencyCode=USD), [budget child-compartment coverage](https://docs.oracle.com/en-us/iaas/Content/Billing/Concepts/budgetsoverview.htm). Evidence, Graphify output, price/quota inventories and cost assumptions are under ignored `.build/m5/`. Full application tests are deferred to the M5 final integration boundary; unchanged accepted-source verification is reused.

### OKE candidate streaming deployment (not cutover)

M5.2 infrastructure acceptance is committed as `91e467b07138e841612c4f7543191c82014f8c0c`. The separately approved7-repository plan applied successfully (SHA-256 `fc3044489c892936f6033271fcb4669d5d18215d14199b49f346c2feeeae8cc4`); all copied observability/policy graphs and the accepted materializer image were independently read and hashed. Source/destination identities, platform children, configurations and layers are retained in ignored `.build/m5/additional-registry-integrity.json`. Image exceptions remain digest-specific development approvals, not production qualification.

`charts/liquiditygraph/values-oke.yaml` is exclusively for a new OKE release. It preserves separate qualified inference/materializer images, uses configurable private pull Secrets, retained50Gi RWO CSI claims, and disables the unqualified optional Flink metrics reporter. Existing chart defaults remain compatible with previous profiles; do not apply this overlay to the frozen K3s release. Supply one explicit simulation ID and create existing-contract Redis server/client Secrets privately; both clients must match that ID and retain600-second retention. Refresh worker-instance-principal pull credentials before an expired credential/cache miss; no automatic refresh is implemented.

Candidate OKE releases are `liquiditygraph` revision3 and `lg-observability` revision3. A fresh five-transaction run plus one watermark record produced five Redis feature snapshots; five online requests returned HTTP200 and exactly matched independent bundled-model probabilities. Model SHA-256 remained `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`; request latencies were2.60–47.10ms in this bounded educational check. Tempo trace `3668de9da8fc44a899b2b259d0a4f791` contains five verified server spans and five prediction children; five structured Loki records match their trace, active server span and response request IDs. Prometheus reports five predictions and three intended targets UP (inference/materializer/cAdvisor). These are new-cluster candidate results, not proof of historic Kafka offsets, checkpoint restoration or full100GiB batch processing.

Two actual candidate failures and corrections are preserved. Kafka rejected ext4 `lost+found` at a CSI filesystem root: the stopped candidate's initialized KRaft files were atomically moved within its same PVC to `broker/`, preserving the `meta.properties` checksum; the OKE overlay now selects that subdirectory, with path validation. No old Kafka files were touched or removed. Grafana's accepted slim image attempted automatic external plugin downloads and exceeded256Mi scratch. The OKE chart path disables automatic plugin installation/admin. The official Prometheus datasource plugin13.3.2 was checksum-verified and installed using a bounded init step; Grafana signature verification, authenticated dashboard read and live Prometheus query passed. The registry-aware observability chart generator takes `--images`, `--pull-secret` and `--grafana-plugin-image`; existing non-OKE generation is unchanged.

Focused migration checks:28 Helm, observability and infrastructure tests pass; Ruff, formatting and `git diff --check` pass. No application code/dependency/image was rebuilt and no unrelated full suite was repeated. Evidence is ignored under `.build/m5/{candidate-online-acceptance.json,candidate-trace-log-acceptance.json,candidate-observability.json,kafka-layout-move-result.json,oke-final-focused-tests.log}`. Original K3s release revisions1/10, protected PVCs, MLflow artifacts and800 dataset objects remain preserved. Cutover/old-VM retirement is still unauthorized; persistent-state migration and release publication remain open. M5.2-R1 GitOps sync, drift and rollback acceptance has since passed; see the current M5.2 entry above.

OKE Grafana acceptance completed with only the official Prometheus datasource plugin13.3.2. AMD64 ZIP SHA-256 `e4a7abf4b3a6fc56bfae0dce56868941555b7107376ac516644d45df6aa5e60f` matches the official catalog; the new artifact scan reports0 HIGH/CRITICAL. Grafana verified its signature as valid and served an authenticated dashboard plus a live Prometheus prediction query. `infra/oke/install_grafana_plugin.py` verifies size, expansion bounds, paths and checksum before writing; its existing qualified application init image mounts the resulting plugin read-only. Automatic bulk plugin installation remains disabled. Reproduce OKE chart generation with the existing `--images`/`--pull-secret` options and `--grafana-plugin-image` set to the qualified OCIR inference digest; no image rebuild is needed. Evidence: `.build/m5/grafana-qualified-plugin-acceptance.json`, plugin catalog, SBOM and scan.

Owner direction for remaining migration: preserve historical K3s state/evidence and use fresh deterministic synthetic OKE runs; migrating every historical Kafka message/Redis snapshot is no longer required. This does not authorize old-platform destruction or claim old checkpoint restoration. The additional-spending target is$50; no further compute is planned. The existing48h overlap review remains mandatory, and retained volumes/registry remain billable. Subsequent MinIO/full KFP qualification remains subject to the existing license and security gates.

OKE fresh batch acceptance: the existing Airflow scheduler DAG `liquiditygraph_cloud_batch`, run `oci-dataset-1`, completed `spark_delta` then `trino_verify` in dependency order. Spark4.1.4 wrote and independently read Delta; Trino484 queried10,000 rows/10,000 distinct IDs and503,736 integer cents, matching the independently generated reference. Actual processed input was2,657,345 physical bytes (SHA-256 `970dddede423074b5a162cb4f0b060f2ff29cddbebd0a7f4834be6a27c1da882`), not the100GiB stored dataset or the earlier1.09-million-record qualification. The synthetic pilot uses5 institutions,10,000 transactions, seed42, pressure scenario,2026-12-27T00:00:00Z start,0.001-second spacing,1000 opening cents and100 maximum transaction cents. No dataset object was regenerated/downloaded.

For OKE batch reproduction, generate a fresh bounded partition and its independent record/amount/physical-byte reference on `oke-batch-data`, then run `python -m infra.oke.render_batch REFERENCE.json` and apply the rendered manifests to the explicitly verified OKE kubeconfig. The renderer reuses the accepted scheduler DAG, Spark task and Trino configuration; it replaces only hostPath/local-image assumptions with one50Gi retained RWO claim, private OCIR digests and explicit pull Secret. It never resets existing output: the existing Spark `errorifexists` behavior is preserved. Select the OKE batch profile by suspending only new-cluster Flink JM/TM/materializer (checkpoint PVCs retained); Airflow scales Trino down for Spark and up for SQL. Do not use the K3s-only profile helper on OKE. Protected original K3s workloads remain unchanged. Batch evidence: `.build/m5/oke-airflow-acceptance.json` and `spark-oke-acceptance.json`; failed generator import-path attempt is retained and the successful attempt explicitly setsPYTHONPATH=/app. Airflow logs are credential-filtered before persistence; the temporary loopback credential is not copied into Git.

OKE standalone Hera/MLflow acceptance: workflow `lg-hera-oke-m5` completed preprocessing→training→evaluation→MLflow registration using the existing7200-row DVC dataset (SHA-256 `2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88`). Model version1 in the fresh private OKE registry has run `d5f765b8c72e4ceea4b89976c41513de`; independent API artifact download matched model SHA-256 `6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949`. Validation1200 rows/F1=0.8732782369146006. This is standalone Hera/Argo acceptance, not full KFP compliance; original K3s registry history remains preserved separately.

OKE serving/Eventing acceptance: private InferenceService `liquiditygraph` returned HTTP200 twice with identical probability0.24726693238401, model `liquiditygraph-logistic` version1, and independent prediction parity. Knative automatically scaled to zero; the next request cold-started a new Pod in8.223 seconds. A fresh request then produced one synthetic anomaly CloudEvent through a Ready private InMemoryChannel (HTTP202); the receiver returned204 and logged the same event ID and decision payload SHA-256. Delivery is best-effort/in-memory; no durability or exactly-once property is claimed. Evidence: `.build/m5/kserve-oke-acceptance.json` and `.build/m5/oke-eventing-acceptance.json`.

After the serving/Eventing check, Trino was restored to1/1 Ready. A post-restart SQL attempt found that its filesystem catalog schema/table registration is runtime metadata. Replaying the existing Airflow registration steps against the retained PVC restored the SQL view; `SELECT count(*), count(DISTINCT event_id), sum(amount)` returned `[10000,10000,503736]`. Delta files persisted, while Trino schema/table registration must be recreated by the batch workflow after Pod restart. Evidence: `.build/m5/trino-post-profile-query.json`.

Final observed OKE state: one worker Ready, active Pod limits5.3vCPU/20,992MiB, observed working set6,166,540,288 bytes and filesystem free68,317,036,544 bytes. No NodePort or LoadBalancer Service is present. Original K3s Helm revisions1/10 and protected Kafka, Redis and Flink PVC UIDs were reconfirmed read-only. Current batch selection keeps Trino Ready, Flink JM/TM/materializer at0 and the Hera controller at0. KServe predictors remain Knative-autoscaler-owned.

`infra/oke/mlflow.yaml` and `hera-runtime.yaml` reuse the approved immutable images in OCIR and retained50Gi CSI claims. Controller manifests default to zero training replicas; select training only after batch completes and Trino is suspended, then restore the batch selection afterward. Apply the existing qualified Argo CRDs with server-side apply (large client-side annotations exceed the API limit), create namespace-scoped worker-read-only OCIR pull Secrets, stage the checksum-matched DVC dataset onto `hera-training-data`, and author the existing `scripts/hera_workflow.py` workflow with the cached Hera7.2.0 tooling. For OKE, replace only GHCR references/pull Secret with their byte-identical OCIR forms. Four stages run sequentially, and the MLflow NetworkPolicy permits only workflow-labelled training Pods on TCP5000.

Registration initially failed while MLflow repeatedly exceeded its2Gi container cap and was OOM-killed. The OKE-only registry manifest now caps memory at4Gi and bounds numerical-library threads; this is within the24Gi aggregate limit and adds no infrastructure. After readiness recovery, the supported `argo retry` command reran only failed registration nodes; successful preprocessing/training/evaluation and their retained artifacts were preserved. Model/metric/lineage acceptance evidence and failed attempts are under ignored `.build/m5/{hera-oke-acceptance.json,hera-completed-workflow.json,mlflow-pod-diagnostics.json}`. No historical K3s data was migrated, rewritten or deleted.

M5.2-R2 release acceptance: CI52080816978 published the approved inference OCI index `sha256:cf2f052c7fba75fbb1b41c28f51eb6ccc90cb990785f56be3e773eff41d9996e`. The deployment-only Argo target is `infra/oke/inference-promotion`, with rollback in `infra/oke/inference-rollback`; manual sync pins the reviewed Git revision. OKE promotion, Ready/Synced/Healthy status, five-vector independent prediction parity and protected PVC preservation passed after renewing the existing short-lived OCIR bearer. See ROADMAP and ignored `.build/m5/application-promotion-final.json` for actual evidence. Short-lived pull credentials expire and require renewal before cache misses; do not confuse this credential with a separately scoped read-only OCI user. M5.3 MinIO licensing and full KFP gates remain unresolved.
