import pytest

from scripts.oci_workload_profile import limits, targets


def deployment(namespace, name):
    return {"metadata": {"namespace": namespace, "name": name}}


def test_profile_preserves_protected_workloads():
    deployments = [
        deployment("liquiditygraph", "liquiditygraph-inference"),
        deployment("lg-registry", "mlflow"),
        deployment("kserve", "kserve-controller-manager"),
        deployment("lg-batch", "trino-delta"),
    ]
    assert targets("batch", deployments) == [
        ("kserve", "kserve-controller-manager", 0),
        ("lg-batch", "trino-delta", 1),
    ]
    assert targets("serving", deployments)[0] == ("lg-batch", "trino-delta", 0)
    assert all(x[2] == 0 for x in targets("training", deployments))
    assert targets("training", [deployment("lg-training", "workflow-controller")]) == [
        ("lg-training", "workflow-controller", 1)
    ]


def test_resource_gate_refuses_overbudget_activation():
    pod = {
        "metadata": {"namespace": "lg-batch"},
        "status": {"phase": "Running"},
        "spec": {
            "containers": [{"resources": {"limits": {"cpu": "6", "memory": "24Gi"}}}]
        },
    }
    assert limits([pod]) == {"cpu": 6, "memory_mib": 24576}
    with pytest.raises(ValueError, match="ceiling"):
        limits([pod, pod])


def test_resume_starts_dependencies_before_waiting(monkeypatch):
    import json
    import shutil
    import sys

    from scripts import oci_workload_profile as profile

    ds = [deployment("knative-serving", n) for n in ("activator", "autoscaler")]
    for d in ds:
        d["spec"] = {
            "selector": {"matchLabels": {"app": d["metadata"]["name"]}},
            "template": {
                "spec": {
                    "containers": [
                        {"resources": {"limits": {"cpu": "25m", "memory": "512Mi"}}}
                    ]
                }
            },
        }
    calls = []

    def kube(*args):
        calls.append(args)
        if args[:2] == ("get", "node"):
            return json.dumps(
                {"status": {"nodeInfo": {"kubeletVersion": "v1.35.12+k3s1"}}}
            )
        if args[:2] == ("get", "deployments"):
            return json.dumps({"items": ds})
        return json.dumps({"items": []})

    monkeypatch.setattr(profile, "kubectl", kube)
    monkeypatch.setattr(profile.socket, "gethostname", lambda: "liquiditygraph")
    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda _: shutil._ntuple_diskusage(100 * 1024**3, 0, 100 * 1024**3),
    )
    monkeypatch.setattr(sys, "argv", ["profile", "serving"])
    profile.main()
    scales = [i for i, c in enumerate(calls) if c[0] == "scale"]
    waits = [i for i, c in enumerate(calls) if c[0] == "rollout"]
    assert max(scales) < min(waits)


def test_leaving_training_refuses_active_workflow(monkeypatch):
    import json
    import shutil
    import sys

    from scripts import oci_workload_profile as profile

    calls = []

    def kube(*args):
        calls.append(args)
        if args[:2] == ("get", "node"):
            return json.dumps(
                {"status": {"nodeInfo": {"kubeletVersion": "v1.35.12+k3s1"}}}
            )
        if args[:2] == ("get", "deployments"):
            return json.dumps(
                {"items": [deployment("lg-training", "workflow-controller")]}
            )
        return json.dumps({"items": [{"status": {"phase": "Running"}}]})

    monkeypatch.setattr(profile, "kubectl", kube)
    monkeypatch.setattr(profile.socket, "gethostname", lambda: "liquiditygraph")
    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda _: shutil._ntuple_diskusage(100 * 1024**3, 0, 100 * 1024**3),
    )
    monkeypatch.setattr(sys, "argv", ["profile", "batch"])
    with pytest.raises(ValueError, match="Active training workflow"):
        profile.main()
    assert not any(c[0] == "scale" for c in calls)
