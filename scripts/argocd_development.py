"""Render the explicitly excepted, development-only namespaced Argo CD installer."""

import hashlib
import ipaddress
import json
import urllib.request
from pathlib import Path

import yaml

IMAGE = "quay.io/argoproj/argocd@sha256:8072bb32c65a4a95321c0fbb987924acdfe5ac7b5c4f00895e7ab7bd200e00f2"
UPSTREAM_SHA256 = "4085696c4a88727a8e7c3c8b6c847b34c894faf4fff01ec2c8f573474f17bdb7"
REDIS = "ghcr.io/nhatminh06/liquiditygraph-redis@sha256:301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097"


def render(raw, github_addresses):
    if hashlib.sha256(raw).hexdigest() != UPSTREAM_SHA256:
        raise ValueError("upstream installation identity mismatch")
    documents = []
    limits = {
        "argocd-application-controller": "512Mi",
        "argocd-repo-server": "512Mi",
        "argocd-server": "256Mi",
        "argocd-redis": "128Mi",
    }
    for doc in yaml.safe_load_all(raw):
        if not doc:
            continue
        name = doc["metadata"]["name"]
        if any(word in name for word in ("dex", "notifications", "applicationset")):
            continue
        if doc["kind"] in {"ClusterRole", "ClusterRoleBinding"}:
            raise ValueError("cluster-wide permissions forbidden")
        if name == "argocd-redis" and doc["kind"] in {"Role", "RoleBinding"}:
            continue
        doc["metadata"]["namespace"] = "argocd"
        if doc["kind"] == "ConfigMap" and name == "argocd-cm":
            doc["data"] = {
                "application.resourceTrackingMethod": "annotation",
                "admin.enabled": "true",
                "resource.inclusions": yaml.safe_dump(
                    [
                        {"apiGroups": [group], "kinds": kinds, "clusters": ["*"]}
                        for group, kinds in (
                            (
                                "",
                                [
                                    "Service",
                                    "ServiceAccount",
                                    "PersistentVolumeClaim",
                                    "Pod",
                                    "Event",
                                ],
                            ),
                            ("apps", ["Deployment", "StatefulSet", "ReplicaSet"]),
                            ("batch", ["Job"]),
                            ("networking.k8s.io", ["NetworkPolicy"]),
                        )
                    ]
                ),
                "url": "https://localhost:18090",
            }
        if doc["kind"] == "ConfigMap" and name == "argocd-rbac-cm":
            doc["data"] = {"policy.default": "role:readonly", "scopes": "[groups]"}
        if doc["kind"] == "ConfigMap" and name == "argocd-cmd-params-cm":
            doc["data"] = {
                "reposerver.parallelism.limit": "1",
                "controller.operation.processors": "1",
                "controller.status.processors": "1",
            }
        if doc["kind"] in {"Deployment", "StatefulSet"}:
            pod = doc["spec"]["template"]["spec"]
            pod["imagePullSecrets"] = [{"name": "ghcr-pull"}]
            for container in pod.get("containers", []) + pod.get("initContainers", []):
                container["image"] = REDIS if container["name"] == "redis" else IMAGE
                container["resources"] = {
                    "requests": {"cpu": "50m", "memory": "64Mi"},
                    "limits": {
                        "cpu": "500m",
                        "memory": limits[name],
                        "ephemeral-storage": "256Mi",
                    },
                }
            if name == "argocd-repo-server":
                for container in pod.get("containers", []) + pod.get(
                    "initContainers", []
                ):
                    container["resources"]["limits"]["ephemeral-storage"] = "1Gi"
            for volume in pod.get("volumes", []):
                if "emptyDir" in volume:
                    volume["emptyDir"]["sizeLimit"] = (
                        "512Mi" if volume["name"] == "var-files" else "128Mi"
                    )
            if name == "argocd-redis":
                pod.pop("initContainers", None)
                pod["automountServiceAccountToken"] = False
                pod["securityContext"]["runAsUser"] = 1000
                pod["containers"][0]["args"] = [
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                    "--requirepass",
                    "$(REDIS_PASSWORD)",
                ]
        if doc["kind"] == "Service":
            doc["spec"]["type"] = "ClusterIP"
        if doc["kind"] == "NetworkPolicy":
            continue
        documents.append(doc)
    documents += [
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": {
                "name": "liquiditygraph-gitops",
                "namespace": "liquiditygraph",
            },
            "rules": [
                {
                    "apiGroups": [""],
                    "resources": ["pods", "events"],
                    "verbs": ["get", "list", "watch"],
                },
                {
                    "apiGroups": [""],
                    "resources": [
                        "services",
                        "serviceaccounts",
                        "persistentvolumeclaims",
                    ],
                    "verbs": ["get", "list", "watch", "create", "update", "patch"],
                },
                {
                    "apiGroups": ["apps"],
                    "resources": ["deployments", "statefulsets", "replicasets"],
                    "verbs": ["get", "list", "watch", "create", "update", "patch"],
                },
                {
                    "apiGroups": ["batch"],
                    "resources": ["jobs"],
                    "verbs": ["get", "list", "watch", "create", "update", "patch"],
                },
                {
                    "apiGroups": ["networking.k8s.io"],
                    "resources": ["networkpolicies"],
                    "verbs": ["get", "list", "watch", "create", "update", "patch"],
                },
            ],
        },
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": {
                "name": "liquiditygraph-gitops",
                "namespace": "liquiditygraph",
            },
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": "liquiditygraph-gitops",
            },
            "subjects": [
                {
                    "kind": "ServiceAccount",
                    "name": "argocd-application-controller",
                    "namespace": "argocd",
                }
            ],
        },
    ]
    view_role = json.loads(
        json.dumps(
            next(
                d
                for d in documents
                if d["kind"] == "Role"
                and d["metadata"]["name"] == "liquiditygraph-gitops"
            )
        )
    )
    view_role["metadata"]["name"] = "liquiditygraph-gitops-view"
    for rule in view_role["rules"]:
        rule["verbs"] = ["get", "list", "watch"]
    documents.append(view_role)
    documents.append(
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": {
                "name": "liquiditygraph-gitops-view",
                "namespace": "liquiditygraph",
            },
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": "liquiditygraph-gitops-view",
            },
            "subjects": [
                {
                    "kind": "ServiceAccount",
                    "name": "argocd-server",
                    "namespace": "argocd",
                }
            ],
        }
    )
    namespace_peer = {"podSelector": {}}
    ports = [{"protocol": "TCP", "port": p} for p in (6379, 8080, 8081, 8082)]
    documents.append(
        {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": "argocd-development", "namespace": "argocd"},
            "spec": {
                "podSelector": {},
                "policyTypes": ["Ingress", "Egress"],
                "ingress": [{"from": [namespace_peer], "ports": ports}],
                "egress": [
                    {"to": [namespace_peer], "ports": ports},
                    {
                        "to": [
                            {
                                "namespaceSelector": {
                                    "matchLabels": {
                                        "kubernetes.io/metadata.name": "kube-system"
                                    }
                                },
                                "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
                            }
                        ],
                        "ports": [{"protocol": p, "port": 53} for p in ("UDP", "TCP")],
                    },
                    {
                        "to": [
                            {"ipBlock": {"cidr": "10.96.0.1/32"}},
                            {"ipBlock": {"cidr": "172.18.0.2/32"}},
                        ],
                        "ports": [{"protocol": "TCP", "port": p} for p in (443, 6443)],
                    },
                ],
            },
        }
    )
    documents.append(
        {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {"name": "argocd-github", "namespace": "argocd"},
            "spec": {
                "podSelector": {
                    "matchLabels": {"app.kubernetes.io/name": "argocd-repo-server"}
                },
                "policyTypes": ["Egress"],
                "egress": [
                    {
                        "to": [
                            {
                                "ipBlock": {
                                    "cidr": str(
                                        ipaddress.ip_network(
                                            ip if "/" in ip else ip + "/32"
                                        )
                                    )
                                }
                            }
                            for ip in github_addresses
                        ],
                        "ports": [{"protocol": "TCP", "port": 443}],
                    }
                ],
            },
        }
    )
    return documents


if __name__ == "__main__":
    path = Path(".build/m45/namespace-install.yaml")
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(
            urllib.request.urlopen(
                "https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/manifests/namespace-install.yaml",
                timeout=30,
            ).read()
        )
    with urllib.request.urlopen("https://api.github.com/meta", timeout=30) as response:
        metadata = json.load(response)
    Path(".build/m45/github-meta.json").write_text(json.dumps(metadata))
    ips = [
        network
        for network in metadata["git"]
        if ipaddress.ip_network(network).version == 4
    ]
    print(
        json.dumps(
            {
                "apiVersion": "v1",
                "kind": "List",
                "items": render(path.read_bytes(), ips),
            }
        )
    )
