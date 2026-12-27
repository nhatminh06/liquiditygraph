"""OKE qualification must preserve networking ownership and retained storage."""

from pathlib import Path

import yaml


def documents(name):
    return list(yaml.safe_load_all(Path(f"infra/oke/{name}").read_text()))


def test_firewall_cannot_take_over_cni_or_write_cluster_objects():
    resources = documents("network-policy.yaml")
    daemon = next(item for item in resources if item["kind"] == "DaemonSet")
    pod = daemon["spec"]["template"]["spec"]
    container = pod["containers"][0]
    assert set(container["args"]) == {
        "--run-router=false",
        "--run-firewall=true",
        "--run-service-proxy=false",
        "--enable-cni=false",
    }
    assert container["image"].endswith(
        "@sha256:42e2ba1d1b112c472d7762086967a03c8cb64491ca5fcaa84611d6599d3bd23b"
    )
    assert container["resources"]["limits"] == {"cpu": "250m", "memory": "256Mi"}
    paths = [v["hostPath"]["path"] for v in pod["volumes"] if "hostPath" in v]
    assert not any(path.startswith(("/etc/cni", "/opt/cni")) for path in paths)
    role = next(item for item in resources if item["kind"] == "ClusterRole")
    assert all(set(rule["verbs"]) <= {"get", "list", "watch"} for rule in role["rules"])
    assert not any("secrets" in rule["resources"] for rule in role["rules"])


def test_qualification_uses_private_retained_storage_and_unprivileged_images():
    storage = documents("storage.yaml")[0]
    assert storage["reclaimPolicy"] == "Retain"
    assert storage["volumeBindingMode"] == "WaitForFirstConsumer"
    resources = documents("qualification.yaml")
    claim = next(item for item in resources if item["kind"] == "PersistentVolumeClaim")
    assert claim["spec"]["storageClassName"] == storage["metadata"]["name"]
    assert claim["spec"]["resources"]["requests"]["storage"] == "50Gi"
    cpu = memory = 0
    for resource in resources:
        if resource["kind"] == "Service":
            assert resource["spec"]["type"] == "ClusterIP"
        elif resource["kind"] in {"Pod", "Job"}:
            pod = resource["spec"]
            if resource["kind"] == "Job":
                assert pod["activeDeadlineSeconds"] <= 120
                assert pod["backoffLimit"] == 0
                pod = pod["template"]["spec"]
            assert not pod["automountServiceAccountToken"]
            assert pod["securityContext"]["runAsNonRoot"]
            assert not any("hostPath" in v for v in pod.get("volumes", []))
            for container in pod["containers"]:
                assert container["image"].startswith("ord.ocir.io/")
                assert "@sha256:" in container["image"]
                assert not container["securityContext"]["allowPrivilegeEscalation"]
                limits = container["resources"]["limits"]
                cpu += int(limits["cpu"].removesuffix("m"))
                memory += int(limits["memory"].removesuffix("Mi"))
    assert cpu <= 1000 and memory <= 1536
    policies = documents("qualification-network.yaml")
    server_policy = next(
        p for p in policies if p["metadata"]["name"] == "m5-server-allow-client"
    )
    allowed = server_policy["spec"]["ingress"][0]["from"][0]["podSelector"][
        "matchLabels"
    ]
    clients = [
        r
        for r in resources
        if r["kind"] == "Pod" and "m5-client" in r["metadata"].get("labels", {})
    ]
    assert (
        sum(
            all(c["metadata"]["labels"].get(k) == v for k, v in allowed.items())
            for c in clients
        )
        == 1
    )


def test_plugin_checksum_is_required_before_writing(tmp_path):
    import io

    import pytest

    from infra.oke.install_grafana_plugin import install

    calls = []

    def wrong_archive(url, timeout):
        calls.append((url, timeout))
        return io.BytesIO(b"not the approved archive")

    with pytest.raises(ValueError, match="checksum"):
        install(tmp_path, wrong_archive)
    assert calls[0][1] == 30
    assert not list(tmp_path.iterdir())
