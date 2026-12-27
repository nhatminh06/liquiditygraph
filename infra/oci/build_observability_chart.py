"""Package existing OCI manifests as an independent observability Helm release."""

import argparse
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
MONITORING = {
    "oci-prometheus-config",
    "oci-prometheus",
    "oci-prometheus-node-metrics",
    "oci-grafana-config",
    "oci-grafana",
}


def documents(path: Path):
    return [item for item in yaml.safe_load_all(path.read_text()) if item]


def make_chart(
    destination: Path, *, images=None, pull_secret=None, grafana_plugin_image=None
) -> None:
    templates = destination / "templates"
    templates.mkdir(parents=True, exist_ok=True)
    (destination / "Chart.yaml").write_text(
        "apiVersion: v2\nname: oci-observability\nversion: 0.1.0\ntype: application\n"
    )

    items = [
        item
        for item in documents(ROOT / "infra/oci/monitoring.yaml")
        if item["metadata"]["name"] in MONITORING
    ]
    items += documents(ROOT / "infra/oci/logging-tracing.yaml")
    items += documents(ROOT / "infra/oci/auth-proxy.yaml")

    prometheus = next(
        item for item in items if item["metadata"]["name"] == "oci-prometheus-config"
    )
    config = yaml.safe_load(prometheus["data"]["prometheus.yml"])
    config["scrape_configs"] = [
        job
        for job in config["scrape_configs"]
        if job["job_name"] in {"inference", "materializer", "kubernetes-cadvisor"}
    ]
    prometheus["data"]["prometheus.yml"] = yaml.safe_dump(config, sort_keys=False)

    for name, component, source, ports in (
        ("oci-observability-scrape", None, "oci-prometheus", [8000, 8082, 9249]),
        ("oci-inference-gateway-ingress", "inference", "oci-inference-nginx", [8000]),
    ):
        labels = {
            "app.kubernetes.io/instance": "liquiditygraph",
            "app.kubernetes.io/name": "liquiditygraph",
        }
        if component:
            labels["app.kubernetes.io/component"] = component
        items.append(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": name, "namespace": "liquiditygraph"},
                "spec": {
                    "podSelector": {"matchLabels": labels},
                    "policyTypes": ["Ingress"],
                    "ingress": [
                        {
                            "from": [{"podSelector": {"matchLabels": {"app": source}}}],
                            "ports": [
                                {"protocol": "TCP", "port": port} for port in ports
                            ],
                        }
                    ],
                },
            }
        )

    items.append(
        {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {
                "name": "oci-inference-tempo-egress",
                "namespace": "liquiditygraph",
            },
            "spec": {
                "podSelector": {
                    "matchLabels": {
                        "app.kubernetes.io/instance": "liquiditygraph",
                        "app.kubernetes.io/name": "liquiditygraph",
                        "app.kubernetes.io/component": "inference",
                    }
                },
                "policyTypes": ["Egress"],
                "egress": [
                    {
                        "to": [{"podSelector": {"matchLabels": {"app": "oci-tempo"}}}],
                        "ports": [{"protocol": "TCP", "port": 4318}],
                    }
                ],
            },
        }
    )

    if images is not None:
        deployments = [item for item in items if item["kind"] == "Deployment"]
        if set(images) != {item["metadata"]["name"] for item in deployments}:
            raise ValueError(
                "registry mapping must cover exactly the deployed components"
            )
        if not pull_secret:
            raise ValueError("private registry mapping requires a pull Secret")
        for item in deployments:
            image = images[item["metadata"]["name"]]
            if not re.fullmatch(r"[^\s]+@sha256:[a-f0-9]{64}", image):
                raise ValueError("registry mapping requires immutable image references")
            pod = item["spec"]["template"]["spec"]
            pod["containers"][0]["image"] = image
            pod["imagePullSecrets"] = [{"name": pull_secret}]
            if item["metadata"]["name"] == "oci-grafana":
                # Slim images otherwise download unqualified plugins and overflow scratch.
                pod["containers"][0]["env"].extend(
                    [
                        {"name": "GF_PLUGINS_PREINSTALL_DISABLED", "value": "true"},
                        {"name": "GF_PLUGINS_PLUGIN_ADMIN_ENABLED", "value": "false"},
                    ]
                )

    if grafana_plugin_image:
        if images is None or not re.fullmatch(
            r"[^\s]+@sha256:[a-f0-9]{64}", grafana_plugin_image
        ):
            raise ValueError("plugin installer requires qualified registry image")
        script = (ROOT / "infra/oke/install_grafana_plugin.py").read_text()
        items.append(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "oke-grafana-plugin",
                    "namespace": "liquiditygraph",
                },
                "data": {"install.py": script},
            }
        )
        grafana = next(
            i
            for i in items
            if i["kind"] == "Deployment" and i["metadata"]["name"] == "oci-grafana"
        )
        pod = grafana["spec"]["template"]["spec"]
        pod["securityContext"]["fsGroup"] = 472
        pod["volumes"].extend(
            [
                {"name": "qualified-plugin", "emptyDir": {"sizeLimit": "128Mi"}},
                {
                    "name": "plugin-installer",
                    "configMap": {"name": "oke-grafana-plugin"},
                },
            ]
        )
        pod["containers"][0]["volumeMounts"].append(
            {
                "name": "qualified-plugin",
                "mountPath": "/var/lib/grafana/plugins",
                "readOnly": True,
            }
        )
        pod["initContainers"] = [
            {
                "name": "qualified-plugin",
                "image": grafana_plugin_image,
                "command": ["python", "/installer/install.py"],
                "securityContext": {
                    "runAsUser": 472,
                    "runAsGroup": 472,
                    "runAsNonRoot": True,
                    "allowPrivilegeEscalation": False,
                    "readOnlyRootFilesystem": True,
                    "capabilities": {"drop": ["ALL"]},
                },
                "resources": {
                    "requests": {"cpu": "25m", "memory": "64Mi"},
                    "limits": {"cpu": "100m", "memory": "256Mi"},
                },
                "volumeMounts": [
                    {"name": "qualified-plugin", "mountPath": "/plugins"},
                    {
                        "name": "plugin-installer",
                        "mountPath": "/installer",
                        "readOnly": True,
                    },
                ],
            }
        ]

    (templates / "components.yaml").write_text(
        "".join("---\n" + yaml.safe_dump(item, sort_keys=False) for item in items)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("destination", type=Path)
    parser.add_argument("--images", type=Path)
    parser.add_argument("--pull-secret")
    parser.add_argument("--grafana-plugin-image")
    args = parser.parse_args()
    make_chart(
        args.destination,
        images=json.loads(args.images.read_text()) if args.images else None,
        pull_secret=args.pull_secret,
        grafana_plugin_image=args.grafana_plugin_image,
    )
