"""Validate the small Argo CD manifest set against pinned upstream CRDs."""

import hashlib
from pathlib import Path

import yaml
from jsonschema import Draft4Validator

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = {
    "Application": (
        ROOT / "argocd/schemas/application-crd.yaml",
        "9fd0da3e7097ad6d1af614fabd5c960bc7ddb00d768c3ef485a2fda6e9460df8",
    ),
    "AppProject": (
        ROOT / "argocd/schemas/appproject-crd.yaml",
        "084150a2feccd188a1dee09cd8a3a259dfacecdfb7e10037df78900f60816482",
    ),
}


class UniqueKeyLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate keys at every mapping depth."""


def _unique_mapping(
    loader: UniqueKeyLoader, node: yaml.MappingNode, deep: bool = False
):
    mapping = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError(f"duplicate YAML key: {key}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _unique_mapping
)


def load_manifest(path: Path) -> dict:
    documents = list(yaml.load_all(path.read_text(), Loader=UniqueKeyLoader))
    if len(documents) != 1 or not isinstance(documents[0], dict):
        raise ValueError(f"expected exactly one manifest in {path}")
    return documents[0]


def schema_for(kind: str) -> dict:
    path, expected_hash = SCHEMAS[kind]
    actual_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual_hash != expected_hash:
        raise ValueError(f"pinned {kind} CRD SHA-256 mismatch: {actual_hash}")
    crd = yaml.safe_load(path.read_text())
    version = next(v for v in crd["spec"]["versions"] if v["name"] == "v1alpha1")
    schema = version["schema"]["openAPIV3Schema"]

    def reject_unknown_properties(node: object) -> None:
        if isinstance(node, dict):
            node_type = node.get("type")
            object_type = node_type == "object" or (
                isinstance(node_type, list) and "object" in node_type
            )
            if (
                object_type
                and "properties" in node
                and "additionalProperties" not in node
                and not node.get("x-kubernetes-preserve-unknown-fields")
            ):
                node["additionalProperties"] = False
            for child in node.values():
                reject_unknown_properties(child)
        elif isinstance(node, list):
            for child in node:
                reject_unknown_properties(child)

    reject_unknown_properties(schema)
    return schema


def validate_manifest(manifest: dict) -> list[str]:
    schema = schema_for(manifest["kind"])
    Draft4Validator.check_schema(schema)
    errors = Draft4Validator(schema).iter_errors(manifest)
    return [
        f"{'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}"
        for error in errors
    ]


def validate_application_contract(project: dict, application: dict) -> list[str]:
    errors = []
    project_spec = project["spec"]
    app_spec = application["spec"]
    approved = (
        application["metadata"]
        .get("annotations", {})
        .get("liquiditygraph.io/approved-revision", "")
    )
    source = app_spec.get("source", {})
    destination = app_spec.get("destination", {})
    expected_repo = "https://github.com/nhatminh06/liquiditygraph.git"
    if (
        application["metadata"]
        .get("annotations", {})
        .get("liquiditygraph.io/repository-auth")
        != "external-secret-required"
    ):
        errors.append("private repository requires an externally managed credential")
    if (
        project_spec.get("sourceRepos") != [expected_repo]
        or source.get("repoURL") != expected_repo
    ):
        errors.append("source repository is not allowlisted")
    if source.get("path") != "charts/liquiditygraph" or "sources" in app_spec:
        errors.append("Application must use only the LiquidityGraph Helm chart")
    if (
        not approved
        or len(approved) != 40
        or any(char not in "0123456789abcdef" for char in approved)
        or source.get("targetRevision") != approved
    ):
        errors.append("source revision does not match the approved immutable SHA")
    if app_spec.get("project") != project["metadata"]["name"]:
        errors.append("Application references an unapproved AppProject")
    expected_destination = {
        "server": "https://kubernetes.default.svc",
        "namespace": "liquiditygraph",
    }
    if (
        project_spec.get("destinations") != [expected_destination]
        or destination != expected_destination
    ):
        errors.append("destination is not allowlisted")
    allowed = {
        ("", "Service"),
        ("", "ServiceAccount"),
        ("", "PersistentVolumeClaim"),
        ("apps", "Deployment"),
        ("apps", "StatefulSet"),
        ("batch", "Job"),
        ("networking.k8s.io", "NetworkPolicy"),
    }
    declared = {
        (item.get("group", ""), item["kind"])
        for item in project_spec.get("namespaceResourceWhitelist", [])
    }
    if project_spec.get("clusterResourceWhitelist") != [] or declared != allowed:
        errors.append("AppProject resource allowlist is not the reviewed set")
    policy = app_spec.get("syncPolicy", {})
    if "automated" in policy:
        errors.append("automated synchronization is forbidden")
    options = set(policy.get("syncOptions", []))
    if options != {"Prune=false", "CreateNamespace=false", "FailOnSharedResource=true"}:
        errors.append("sync options differ from the reviewed manual policy")
    values = yaml.safe_load(source.get("helm", {}).get("values", "")) or {}
    enabled = {"kafka", "flink", "redis", "materializer", "producer", "inference"}
    disabled = {"airflow", "mlflow", "minio", "spark", "trino"}
    components = values.get("components", {})
    if (
        values.get("profile") != "streaming"
        or any(components.get(name) is not True for name in enabled)
        or any(components.get(name) is not False for name in disabled)
    ):
        errors.append("blocked workload or missing qualified streaming component")
    qualified = {
        "kafka": "aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb",
        "redis": "301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097",
        "flink": "5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68",
        "application": "cbeb3ee8e1afc5ac4dee9515403f2f9216284240bc158b7eeae16b5a3549bb1e",
    }
    images = values.get("images", {})
    for name, digest in qualified.items():
        repository = "inference" if name == "application" else name
        expected = f"ghcr.io/nhatminh06/liquiditygraph-{repository}@sha256:{digest}"
        if images.get(name) != expected:
            errors.append("unqualified image identities must not be activated")
    if source.get("helm", {}).get("releaseName") != "liquiditygraph":
        errors.append("existing Helm release name must be preserved")
    if values.get("app", {}).get("modelSha256") != (
        "6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949"
    ):
        errors.append("approved model identity must be preserved")
    if (
        values.get("storageClass") != "standard"
        or values.get("flink", {}).get("localCheckpoint") is not True
    ):
        errors.append("existing single-node persistent storage must be preserved")
    if values.get("workloadIdentity") != {"kafka": "", "flink": "", "redis": ""}:
        errors.append("unqualified workload identities must remain empty")
    if project_spec.get("roles", []):
        errors.append("custom AppProject roles are not permitted")
    return errors


def main() -> None:
    project = load_manifest(ROOT / "argocd/project.yaml")
    application = load_manifest(ROOT / "argocd/application.yaml")
    for manifest in (project, application):
        errors = validate_manifest(manifest)
        if errors:
            raise SystemExit(f"{manifest['kind']} schema errors: {errors}")
        print(f"{manifest['kind']}: schema PASS (Argo CD v3.6.7 CRD SHA-256 verified)")
    errors = validate_application_contract(project, application)
    if errors:
        raise SystemExit("GitOps contract errors: " + "; ".join(errors))
    print(
        "GitOps policy: PASS (manual sync, immutable approved revision, qualified images)"
    )


if __name__ == "__main__":
    main()
