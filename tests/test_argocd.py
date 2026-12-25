from copy import deepcopy
from pathlib import Path

import pytest
import yaml

from scripts.argocd_schema import (
    load_manifest,
    validate_application_contract,
    validate_manifest,
)

ROOT = Path(__file__).resolve().parents[1]
PROJECT_PATH = ROOT / "argocd/project.yaml"
APPLICATION_PATH = ROOT / "argocd/application.yaml"


def documents():
    return load_manifest(PROJECT_PATH), load_manifest(APPLICATION_PATH)


def test_argocd_manifests_match_the_pinned_release_crds():
    project, application = documents()
    assert validate_manifest(project) == []
    assert validate_manifest(application) == []


def test_application_uses_only_the_approved_source_and_destination():
    project, application = documents()
    assert validate_application_contract(project, application) == []


@pytest.mark.parametrize(
    "change",
    [
        lambda project: project["spec"].update(sourceRepos=["*"]),
        lambda project: project["spec"].update(
            destinations=[{"server": "*", "namespace": "*"}]
        ),
        lambda project: project["spec"].update(
            clusterResourceWhitelist=[{"group": "*", "kind": "*"}]
        ),
    ],
    ids=("wildcard-repository", "wildcard-destination", "cluster-resources"),
)
def test_appproject_contract_rejects_broader_access(change):
    project, application = documents()
    changed = deepcopy(project)
    change(changed)
    assert validate_application_contract(changed, application)


def test_argocd_schema_rejects_invalid_application_field_types():
    _, application = documents()
    changed = deepcopy(application)
    changed["spec"]["destination"]["namespace"] = ["liquiditygraph"]
    assert any("namespace" in error for error in validate_manifest(changed))


def test_argocd_schema_rejects_unknown_application_fields():
    _, application = documents()
    changed = deepcopy(application)
    changed["spec"]["unapprovedField"] = True
    assert validate_manifest(changed)


@pytest.mark.parametrize(
    "mutation",
    [
        lambda app: app["spec"]["source"].update(targetRevision="main"),
        lambda app: app["spec"]["source"].update(targetRevision="0" * 40),
        lambda app: app["spec"]["source"].update(
            repoURL="https://attacker.invalid/repo.git"
        ),
        lambda app: app["spec"]["source"].update(path="charts/unapproved"),
        lambda app: app["spec"]["destination"].update(namespace="kube-system"),
        lambda app: app["spec"].update(syncPolicy={"automated": {}}),
        lambda app: app["metadata"]["annotations"].pop(
            "liquiditygraph.io/repository-auth"
        ),
    ],
    ids=(
        "mutable-revision",
        "unapproved-revision",
        "unapproved-repository",
        "unapproved-chart-path",
        "unapproved-namespace",
        "auto-sync",
        "missing-external-credential-requirement",
    ),
)
def test_application_contract_rejects_unsafe_changes(mutation):
    project, application = documents()
    changed = deepcopy(application)
    mutation(changed)
    assert validate_application_contract(project, changed)


def test_duplicate_manifest_keys_are_rejected(tmp_path):
    path = tmp_path / "duplicate.yaml"
    path.write_text("apiVersion: v1\nkind: Service\nkind: Job\n")
    with pytest.raises(ValueError, match="duplicate YAML key"):
        load_manifest(path)


def test_gitops_values_preserve_only_qualified_workloads():
    _, application = documents()
    values = yaml.safe_load(application["spec"]["source"]["helm"]["values"])
    assert values["profile"] == "streaming"
    assert {k for k, v in values["components"].items() if v} == {
        "kafka",
        "flink",
        "redis",
        "materializer",
        "producer",
        "inference",
    }
    assert all("@sha256:" in value for value in values["images"].values())
    assert all(not value for value in values["workloadIdentity"].values())


def test_gitops_contract_rejects_workload_activation_without_image_identity():
    project, application = documents()
    changed = deepcopy(application)
    values = yaml.safe_load(changed["spec"]["source"]["helm"]["values"])
    values["images"]["kafka"] = ""
    changed["spec"]["source"]["helm"]["values"] = yaml.safe_dump(values)
    assert any(
        "blocked workload" in error or "image identities" in error
        for error in validate_application_contract(project, changed)
    )


def test_repository_credentials_are_required_but_not_committed():
    project, application = documents()
    assert project["kind"] == "AppProject"
    assert (
        application["metadata"]["annotations"]["liquiditygraph.io/repository-auth"]
        == "external-secret-required"
    )
    assert all(item["kind"] != "Secret" for item in (project, application))


@pytest.mark.parametrize(
    "mutation",
    [
        lambda values: values["components"].update(spark=True),
        lambda values: values["images"].update(
            application="ghcr.io/nhatminh06/liquiditygraph-inference:latest"
        ),
        lambda values: values["app"].update(modelSha256="0" * 64),
        lambda values: values.update(storageClass="other-storage"),
    ],
    ids=("unqualified-component", "mutable-image", "changed-model", "changed-storage"),
)
def test_gitops_rejects_changes_to_qualified_runtime(mutation):
    project, application = documents()
    values = yaml.safe_load(application["spec"]["source"]["helm"]["values"])
    mutation(values)
    application["spec"]["source"]["helm"]["values"] = yaml.safe_dump(values)
    assert validate_application_contract(project, application)


def test_gitops_preserves_existing_helm_release_identity():
    project, application = documents()
    application["spec"]["source"]["helm"]["releaseName"] = "other-release"
    assert validate_application_contract(project, application)
