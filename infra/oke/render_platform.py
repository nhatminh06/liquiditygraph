"""Render accepted platform manifests for a private, bounded OKE profile."""

import argparse
import json
from pathlib import Path

import yaml


def render(source, mirrors):
    text = source
    for original, image in mirrors.items():
        if original.rsplit("@", 1)[1] != image["remote"].rsplit("@", 1)[1]:
            raise ValueError("image digest changed during registry migration")
        text = text.replace(original, image["remote"])
    resources = [d for d in yaml.safe_load_all(text) if d]
    for resource in resources:
        kind = resource["kind"]
        if kind == "HorizontalPodAutoscaler":
            resource["spec"]["minReplicas"] = 1
            resource["spec"]["maxReplicas"] = 1
        if kind == "Service":
            spec = resource["spec"]
            if spec.get("externalIPs"):
                raise ValueError("external service IP refused")
            spec["type"] = "ClusterIP"
            spec.pop("externalTrafficPolicy", None)
            spec.pop("healthCheckNodePort", None)
            for port in spec.get("ports", []):
                port.pop("nodePort", None)
        if kind in {"Deployment", "DaemonSet", "StatefulSet", "Job"}:
            pod = resource["spec"]["template"]["spec"]
            pod["imagePullSecrets"] = [{"name": "ocir-pull"}]
            if kind in {"Deployment", "StatefulSet"}:
                resource["spec"]["replicas"] = 1
            for container in pod.get("containers", []) + pod.get("initContainers", []):
                if not container["image"].startswith("ord.ocir.io/"):
                    raise ValueError("runtime image not mirrored and verified")
                limits = container.setdefault("resources", {}).setdefault("limits", {})
                limits.update(cpu="100m", memory="512Mi")
    return resources


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("mirrors", type=Path)
    args = parser.parse_args()
    print(
        yaml.safe_dump_all(
            render(args.source.read_text(), json.loads(args.mirrors.read_text())),
            sort_keys=False,
        )
    )
