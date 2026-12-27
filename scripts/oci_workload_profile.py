"""Run on the verified OCI host: switch independent workloads without deleting data."""

import argparse
import json
import socket
import subprocess
import time

SERVING = ("cert-manager", "knative-serving", "kourier-system", "kserve")


def kubectl(*args):
    return subprocess.check_output(
        ["sudo", "k3s", "kubectl", *args], text=True, timeout=150
    )


def targets(profile, deployments):
    if profile not in {"streaming", "serving", "batch", "training"}:
        raise ValueError("Unknown profile")
    result = []
    for item in deployments:
        ns = item["metadata"]["namespace"]
        name = item["metadata"]["name"]
        if ns in SERVING:
            # Knative's autoscaler owns generated predictor replicas when resumed.
            generated = name.startswith("liquiditygraph-predictor-")
            if profile == "serving" and generated:
                continue
            result.append((ns, name, int(profile == "serving")))
        elif (ns, name) == ("lg-training", "workflow-controller"):
            result.append((ns, name, int(profile == "training")))
        elif (ns, name) == ("lg-batch", "trino-delta"):
            result.append((ns, name, int(profile == "batch")))
    return sorted(result, key=lambda x: x[2])


def limits(pods):
    cpu = memory = 0.0
    for pod in pods:
        if pod["status"]["phase"] in {"Succeeded", "Failed"}:
            continue
        if pod["metadata"]["namespace"] == "kube-system":
            continue
        for container in pod["spec"]["containers"]:
            values = container["resources"]["limits"]
            c, m = str(values["cpu"]), str(values["memory"])
            cpu += float(c[:-1]) / 1000 if c.endswith("m") else float(c)
            memory += (
                float(m[:-2]) * (1024 if m.endswith("Gi") else 1)
                if m.endswith(("Mi", "Gi"))
                else float(m) / 1048576
            )
    if cpu > 6.00001 or memory > 24576:
        raise ValueError(f"Workload ceiling exceeded: {cpu} CPUs/{memory} MiB")
    return {"cpu": round(cpu, 3), "memory_mib": memory}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "profile", choices=["streaming", "serving", "batch", "training"]
    )
    args = parser.parse_args()
    if socket.gethostname() != "liquiditygraph":
        raise ValueError("Run only through the trusted OCI SSH session")
    node = json.loads(kubectl("get", "node", "liquiditygraph", "-o", "json"))
    if node["status"]["nodeInfo"]["kubeletVersion"] != "v1.35.12+k3s1":
        raise ValueError("Unexpected OCI cluster version")
    import shutil

    if shutil.disk_usage("/srv/liquiditygraph/data").free < 30 * 1024**3:
        raise ValueError("Disk reserve below 30 GiB")
    deployments = json.loads(kubectl("get", "deployments", "-A", "-o", "json"))["items"]
    if args.profile != "training" and any(
        d["metadata"]["namespace"] == "lg-training"
        and d["metadata"]["name"] == "workflow-controller"
        for d in deployments
    ):
        workflows = json.loads(
            kubectl("get", "workflows", "-n", "lg-training", "-o", "json")
        )["items"]
        if any(
            w.get("status", {}).get("phase", "Pending") in {"Pending", "Running"}
            for w in workflows
        ):
            raise ValueError(
                "Active training workflow: wait for completion before switching"
            )
    plan = targets(args.profile, deployments)
    for ns, name, replicas in plan:
        if not replicas:
            kubectl("scale", "deployment", name, "-n", ns, "--replicas=0")
    deadline = time.monotonic() + 630
    while True:
        pods = json.loads(kubectl("get", "pods", "-A", "-o", "json"))["items"]
        projected = list(pods)
        for ns, name, replicas in plan:
            if not replicas:
                continue
            d = next(
                d
                for d in deployments
                if d["metadata"]["namespace"] == ns and d["metadata"]["name"] == name
            )
            labels = d["spec"]["selector"]["matchLabels"]
            present = any(
                p["metadata"]["namespace"] == ns
                and not p["metadata"].get("deletionTimestamp")
                and all(
                    p["metadata"].get("labels", {}).get(k) == v
                    for k, v in labels.items()
                )
                for p in pods
            )
            if not present:
                projected.append(
                    {
                        "metadata": {"namespace": ns},
                        "status": {"phase": "Pending"},
                        "spec": d["spec"]["template"]["spec"],
                    }
                )
        try:
            limits(projected)  # Reserve all dependencies before starting any of them.
            break
        except ValueError:
            if time.monotonic() >= deadline:
                raise TimeoutError("Resource headroom deadline") from None
            time.sleep(1)  # Observe normal drain; never force termination.
    for ns, name, replicas in plan:
        if replicas:
            kubectl("scale", "deployment", name, "-n", ns, "--replicas=1")
    for ns, name, replicas in plan:
        if replicas:
            kubectl(
                "rollout", "status", f"deployment/{name}", "-n", ns, "--timeout=120s"
            )
    pods = json.loads(kubectl("get", "pods", "-A", "-o", "json"))["items"]
    print(
        json.dumps(
            {
                "profile": args.profile,
                "limits": limits(pods),
                "changes": plan,
                "draining_pods": [
                    p["metadata"]["name"]
                    for p in pods
                    if p["metadata"].get("deletionTimestamp")
                ],
            }
        )
    )


if __name__ == "__main__":
    main()
