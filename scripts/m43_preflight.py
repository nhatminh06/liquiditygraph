"""Read-only host gate for a future, separately authorized Argo CD qualification."""

import json
import os
import platform
import shutil
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GIB = 1024**3
TARGET_KUBERNETES = (1, 35)
MIN_CPUS = 6
MIN_AVAILABLE_RAM_GIB = 10
MIN_SWAP_FREE_PERCENT = 50
MIN_PROJECT_FREE_GIB = 30
MAX_PROJECT_SIZE_GIB = 40
MIN_TMP_FREE_GIB = 5
DISK_PULL_BUDGET_GIB = 15
MIN_RUNTIME_FREE_GIB = MIN_PROJECT_FREE_GIB + DISK_PULL_BUDGET_GIB
NETWORK_PROBES = {
    "github": "https://raw.githubusercontent.com/argoproj/argo-cd/v3.6.7/README.md",
    "quay": "https://quay.io/v2/",
    "ecr_public": "https://public.ecr.aws/v2/",
    "docker_hub": "https://registry-1.docker.io/v2/",
}
IMAGE_PLAN = {
    "kindest/node:v1.35.0": 8,
    "quay.io/argoproj/argocd:v3.6.7": 4,
    "public.ecr.aws/docker/library/redis:8.10.1-alpine": 1,
}


def command(args: list[str], timeout: int = 8) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            args, check=False, capture_output=True, text=True, timeout=timeout
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return subprocess.CompletedProcess(args, 127, "", type(exc).__name__)


def meminfo() -> dict[str, int]:
    values = {}
    try:
        lines = Path("/proc/meminfo").read_text().splitlines()
    except OSError, AttributeError:
        return values
    for line in lines:
        key, value = line.split(":", 1)
        fields = value.strip().split()
        if fields and fields[0].isdigit():
            values[key] = int(fields[0]) * 1024
    return values


def project_size() -> int | None:
    result = command(["du", "-s", "-B1", str(ROOT)], timeout=30)
    if result.returncode:
        return None
    try:
        return int(result.stdout.split()[0])
    except IndexError, ValueError:
        return None


def runtime_probe(name: str) -> dict:
    if not shutil.which(name):
        return {"installed": False, "accessible": False}
    version = command([name, "--version"])
    info_args = (
        [name, "info", "--format", "{{.DockerRootDir}}"]
        if name == "docker"
        else [name, "info", "--format", "{{.Store.GraphRoot}}"]
    )
    info = command(info_args)
    list_args = (
        [name, "ps", "-a", "-q"]
        if name == "docker"
        else [name, "ps", "--all", "--quiet"]
    )
    listing = command(list_args)
    root = info.stdout.strip()
    root_ok = bool(root and Path(root).is_dir())
    try:
        root_free = shutil.disk_usage(root).free if root_ok else 0
    except OSError:
        root_free = 0
    return {
        "installed": True,
        "version": version.stdout.strip()[:120]
        if version.returncode == 0
        else "unavailable",
        "accessible": info.returncode == 0 and listing.returncode == 0 and root_ok,
        "existing_container_count": len(
            [line for line in listing.stdout.splitlines() if line.strip()]
        )
        if listing.returncode == 0
        else None,
        "storage_free_bytes": root_free,
    }


def kubectl_version() -> tuple[int | None, int | None, str | None]:
    if not shutil.which("kubectl"):
        return None, None, None
    result = command(["kubectl", "version", "--client", "-o", "json"])
    if result.returncode:
        return None, None, result.stderr.strip()[:160]
    try:
        version = json.loads(result.stdout)["clientVersion"]
        return (
            int(version["major"]),
            int(version["minor"].rstrip("+")),
            version.get("gitVersion"),
        )
    except KeyError, TypeError, ValueError, json.JSONDecodeError:
        return None, None, "unparseable kubectl client version"


def network_probe(url: str) -> dict:
    try:
        request = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(request, timeout=5) as response:
            status = response.status
    except urllib.error.HTTPError as exc:
        status = exc.code
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return {"reachable": False, "result": type(exc).__name__}
    return {"reachable": status in (200, 401), "result": f"HTTP {status}"}


def evaluate_checks(observed: dict) -> dict[str, bool]:
    available_gib = observed["memory_available_bytes"] / GIB
    swap_total = observed["swap_total_bytes"]
    swap_free = observed["swap_free_bytes"]
    swap_ok = swap_total == 0 or swap_free * 100 >= swap_total * MIN_SWAP_FREE_PERCENT
    project_size = observed["project_size_bytes"]
    network = observed.get("network", {})

    def reachable(item: object) -> bool:
        return item.get("reachable", False) if isinstance(item, dict) else item is True

    network_ok = all(reachable(network.get(name)) for name in NETWORK_PROBES)
    kubectl_ok = (
        observed["kubectl_major"],
        observed["kubectl_minor"],
    ) == TARGET_KUBERNETES
    return {
        "linux_host": observed["linux"],
        "supported_architecture": observed.get("architecture") in ("x86_64", "aarch64"),
        "cpu_headroom": observed["cpu_count"] >= MIN_CPUS,
        "available_memory": available_gib >= MIN_AVAILABLE_RAM_GIB,
        "swap_headroom": swap_ok,
        "project_storage_budget": project_size is not None
        and project_size <= MAX_PROJECT_SIZE_GIB * GIB,
        "project_disk_reserve": observed["project_disk_free_bytes"]
        >= MIN_PROJECT_FREE_GIB * GIB,
        "runtime_disk_reserve": observed["runtime_disk_free_bytes"]
        >= MIN_RUNTIME_FREE_GIB * GIB,
        "temporary_storage": observed["tmp_free_bytes"] >= MIN_TMP_FREE_GIB * GIB,
        "container_runtime_read_access": observed["runtime_accessible"],
        "kind_available": observed["kind_present"],
        "kubectl_matches_kubernetes_target": kubectl_ok,
        "helm_available": observed["helm_present"],
        "required_registry_network": network_ok,
    }


def collect() -> dict:
    memory = meminfo()
    try:
        os_release = platform.freedesktop_os_release()
    except OSError:
        os_release = {}
    try:
        cpus = len(os.sched_getaffinity(0))
    except AttributeError, OSError:
        cpus = os.cpu_count() or 0
    project_disk = shutil.disk_usage(ROOT)
    try:
        tmp_free = shutil.disk_usage(Path(os.getenv("TMPDIR", "/tmp"))).free
    except OSError:
        tmp_free = 0
    runtimes = {name: runtime_probe(name) for name in ("docker", "podman")}
    selected_runtime = next(
        (name for name, item in runtimes.items() if item.get("accessible")), None
    )
    runtime_free = (
        runtimes[selected_runtime]["storage_free_bytes"] if selected_runtime else 0
    )
    kubectl_major, kubectl_minor, kubectl_build = kubectl_version()
    network = {name: network_probe(url) for name, url in NETWORK_PROBES.items()}
    observed = {
        "linux": platform.system() == "Linux",
        "architecture": platform.machine(),
        "cpu_count": cpus,
        "memory_available_bytes": memory.get("MemAvailable", 0),
        "swap_total_bytes": memory.get("SwapTotal", 0),
        "swap_free_bytes": memory.get("SwapFree", 0),
        "project_size_bytes": project_size(),
        "project_disk_free_bytes": project_disk.free,
        "runtime_disk_free_bytes": runtime_free,
        "tmp_free_bytes": tmp_free,
        "runtime_accessible": selected_runtime is not None,
        "kind_present": bool(
            shutil.which("kind") and command(["kind", "version"]).returncode == 0
        ),
        "kubectl_major": kubectl_major,
        "kubectl_minor": kubectl_minor,
        "helm_present": bool(
            shutil.which("helm")
            and command(["helm", "version", "--short"]).returncode == 0
        ),
        "network": network,
    }
    checks = evaluate_checks(observed)
    return {
        "decision": "READY_FOR_SEPARATE_OPERATOR_APPROVAL"
        if all(checks.values())
        else "BLOCKED",
        "checks": checks,
        "host": {
            "distribution": os_release.get("PRETTY_NAME", "unknown"),
            "kernel": platform.release(),
            "architecture": platform.machine(),
            "selected_container_runtime": selected_runtime,
            "cpu_count": cpus,
            "memory_available_gib": round(memory.get("MemAvailable", 0) / GIB, 2),
            "swap_total_gib": round(memory.get("SwapTotal", 0) / GIB, 2),
            "swap_free_gib": round(memory.get("SwapFree", 0) / GIB, 2),
            "project_size_gib": round(observed["project_size_bytes"] / GIB, 2)
            if observed["project_size_bytes"] is not None
            else None,
            "project_disk_free_gib": round(project_disk.free / GIB, 2),
            "runtime_storage_free_gib": round(runtime_free / GIB, 2),
            "tmp_disk_free_gib": round(tmp_free / GIB, 2),
        },
        "tools": {
            "docker": runtimes["docker"],
            "podman": runtimes["podman"],
            "kind": command(["kind", "version"]).stdout.strip()[:120]
            if shutil.which("kind")
            else None,
            "kubectl": kubectl_build,
            "helm": command(["helm", "version", "--short"]).stdout.strip()[:120]
            if shutil.which("helm")
            else None,
        },
        "network": network,
        "cluster_plan": {
            "kubernetes": "v1.35.0",
            "argo_cd": "v3.6.7 core, single replica, no public service",
            "container_memory_cap_gib": 8,
            "component_requests_and_limits": {
                "application_controller": {
                    "request_cpu": "500m",
                    "request_memory": "1Gi",
                    "limit_cpu": "1",
                    "limit_memory": "2Gi",
                },
                "repo_server": {
                    "request_cpu": "250m",
                    "request_memory": "512Mi",
                    "limit_cpu": "1",
                    "limit_memory": "1536Mi",
                },
                "redis": {
                    "request_cpu": "100m",
                    "request_memory": "128Mi",
                    "limit_cpu": "500m",
                    "limit_memory": "512Mi",
                },
                "applicationset_controller": {
                    "request_cpu": "100m",
                    "request_memory": "128Mi",
                    "limit_cpu": "500m",
                    "limit_memory": "512Mi",
                },
            },
            "requests_total": {"cpu": "950m", "memory": "1792Mi"},
            "limits_total": {"cpu": "3", "memory": "4608Mi"},
            "kind_node_system_reserve": "2560Mi",
        },
        "planned_image_downloads": [
            {"reference": reference, "reserved_disk_gib": size}
            for reference, size in IMAGE_PLAN.items()
        ],
        "disk_plan": {
            "image_layer_budget_gib": sum(IMAGE_PLAN.values()),
            "logs_and_runtime_margin_gib": DISK_PULL_BUDGET_GIB
            - sum(IMAGE_PLAN.values()),
            "pre_download_runtime_free_minimum_gib": MIN_RUNTIME_FREE_GIB,
            "free_disk_reserve_after_pull_gib": MIN_PROJECT_FREE_GIB,
            "estimate_note": "Planning ceilings, not measured registry sizes; verify platform manifest digests and layer sizes before any pull.",
        },
        "container_runtime_mutations_probed": False,
        "runtime_probe_note": "Only info and container-list read access is tested. Pull/create/start are never attempted by this script.",
        "private_github_auth": "OUT_OF_BAND_REQUIRED; no credential is requested or inspected.",
    }


def main() -> int:
    report = collect()
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["decision"] == "READY_FOR_SEPARATE_OPERATOR_APPROVAL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
