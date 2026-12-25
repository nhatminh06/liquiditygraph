from scripts.m43_preflight import (
    DISK_PULL_BUDGET_GIB,
    MIN_RUNTIME_FREE_GIB,
    evaluate_checks,
)

GIB = 1024**3


def safe_host():
    return {
        "linux": True,
        "architecture": "x86_64",
        "cpu_count": 8,
        "memory_available_bytes": 10 * GIB,
        "swap_total_bytes": 8 * GIB,
        "swap_free_bytes": 4 * GIB,
        "project_size_bytes": 39 * GIB,
        "project_disk_free_bytes": 30 * GIB,
        "runtime_disk_free_bytes": MIN_RUNTIME_FREE_GIB * GIB,
        "tmp_free_bytes": 5 * GIB,
        "runtime_accessible": True,
        "kind_present": True,
        "kubectl_major": 1,
        "kubectl_minor": 35,
        "helm_present": True,
        "network": {
            "github": True,
            "quay": True,
            "ecr_public": True,
            "docker_hub": True,
        },
    }


def test_preflight_accepts_only_a_host_meeting_every_boundary():
    assert all(evaluate_checks(safe_host()).values())


def test_preflight_fails_closed_on_resource_or_runtime_shortfalls():
    host = safe_host()
    host.update(
        memory_available_bytes=9 * GIB,
        swap_free_bytes=GIB,
        project_size_bytes=41 * GIB,
        runtime_disk_free_bytes=(MIN_RUNTIME_FREE_GIB - 1) * GIB,
        tmp_free_bytes=4 * GIB,
        runtime_accessible=False,
    )
    checks = evaluate_checks(host)
    assert not all(checks.values())
    assert not checks["available_memory"]
    assert not checks["swap_headroom"]
    assert not checks["project_storage_budget"]
    assert not checks["runtime_disk_reserve"]
    assert not checks["temporary_storage"]
    assert not checks["container_runtime_read_access"]


def test_preflight_requires_all_registry_routes_and_compatible_kubectl():
    host = safe_host()
    host["network"]["quay"] = False
    host["kubectl_minor"] = 34
    checks = evaluate_checks(host)
    assert not checks["required_registry_network"]
    assert not checks["kubectl_matches_kubernetes_target"]


def test_preflight_rejects_unrecognized_cpu_architecture():
    host = safe_host()
    host["architecture"] = "s390x"
    assert not evaluate_checks(host)["supported_architecture"]


def test_disk_plan_keeps_the_existing_free_space_reserve():
    assert DISK_PULL_BUDGET_GIB == 15
    assert MIN_RUNTIME_FREE_GIB == 45
