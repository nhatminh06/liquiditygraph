"""Check rendered OCI workload limits against the owner-approved node budget."""

import argparse
from pathlib import Path

import yaml

CPU_LIMIT_M = 6000
MEMORY_LIMIT_MI = 24 * 1024


def quantity(value, suffix):
    value = str(value)
    return int(value[: -len(suffix)]) if value.endswith(suffix) else None


def check(rendered):
    cpu = memory = 0
    resources = [item for item in yaml.safe_load_all(rendered) if item]
    hpa_replicas = {
        item["spec"]["scaleTargetRef"]["name"]: item["spec"]["maxReplicas"]
        for item in resources
        if item["kind"] == "HorizontalPodAutoscaler"
    }
    for resource in resources:
        if not resource or resource.get("kind") not in {
            "Deployment",
            "StatefulSet",
            "Job",
        }:
            continue
        pod = resource["spec"]["template"]["spec"]
        replicas = hpa_replicas.get(
            resource["metadata"]["name"], resource["spec"].get("replicas", 1)
        )
        for container in pod.get("containers", []) + pod.get("initContainers", []):
            limits = container["resources"]["limits"]
            cpu += replicas * (
                quantity(limits["cpu"], "m") or 1000 * int(limits["cpu"])
            )
            memory += replicas * (
                quantity(limits["memory"], "Mi")
                or 1024 * int(str(limits["memory"]).removesuffix("Gi"))
            )
    if cpu > CPU_LIMIT_M or memory > MEMORY_LIMIT_MI:
        raise ValueError(f"OCI workload limits exceed budget: {cpu}m/{memory}Mi")
    return cpu, memory


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("rendered", type=Path)
    args = parser.parse_args()
    print(check(args.rendered.read_text()))
