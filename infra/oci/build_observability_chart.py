"""Package existing OCI manifests as an independent observability Helm release."""

import sys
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


def make_chart(destination: Path) -> None:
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

    (templates / "components.yaml").write_text(
        "".join("---\n" + yaml.safe_dump(item, sort_keys=False) for item in items)
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(
            "usage: python infra/oci/build_observability_chart.py OUTPUT_DIR"
        )
    make_chart(Path(sys.argv[1]))
