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


def test_training_and_registry_remain_private_and_csi_backed():
    for name in ["mlflow.yaml", "hera-runtime.yaml"]:
        for item in documents(name):
            if item["kind"] == "Service":
                assert item["spec"].get("type", "ClusterIP") == "ClusterIP"
            if item["kind"] == "PersistentVolumeClaim":
                assert item["spec"]["storageClassName"] == "liquiditygraph-retain"
                assert item["spec"]["resources"]["requests"]["storage"] == "50Gi"
            if item["kind"] == "Deployment":
                pod = item["spec"]["template"]["spec"]
                assert pod["imagePullSecrets"] == [{"name": "ocir-pull"}]
                assert all(
                    c["image"].startswith("ord.ocir.io/") and "@sha256:" in c["image"]
                    for c in pod["containers"]
                )
                assert not any("hostPath" in v for v in pod.get("volumes", []))
                if item["metadata"]["name"] == "mlflow":
                    assert (
                        pod["containers"][0]["resources"]["limits"]["memory"] == "4Gi"
                    )
                    env = {
                        x["name"]: x["value"]
                        for x in pod["containers"][0]["env"]
                        if "value" in x
                    }
                    assert env["OPENBLAS_NUM_THREADS"] == "1"
                if item["metadata"]["name"] == "workflow-controller":
                    assert item["spec"]["replicas"] == 0
                    assert "--namespaced" in pod["containers"][0]["args"]


def test_platform_renderer_preserves_digests_and_removes_public_services():
    import pytest

    from infra.oke.render_platform import render

    original = "example.com/controller@sha256:" + "a" * 64
    remote = "ord.ocir.io/test/controller@sha256:" + "a" * 64
    objects = [
        {
            "apiVersion": "v1",
            "kind": "Service",
            "spec": {
                "type": "LoadBalancer",
                "externalTrafficPolicy": "Local",
                "ports": [{"port": 80, "nodePort": 30000}],
            },
        },
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "spec": {
                "replicas": 3,
                "template": {
                    "spec": {"containers": [{"name": "controller", "image": original}]}
                },
            },
        },
    ]
    result = render(yaml.safe_dump_all(objects), {original: {"remote": remote}})
    assert result[0]["spec"] == {"type": "ClusterIP", "ports": [{"port": 80}]}
    assert result[1]["spec"]["replicas"] == 1
    pod = result[1]["spec"]["template"]["spec"]
    assert pod["imagePullSecrets"] == [{"name": "ocir-pull"}]
    assert pod["containers"][0]["image"] == remote
    with pytest.raises(ValueError, match="digest"):
        render(yaml.safe_dump_all(objects), {original: {"remote": remote[:-1] + "b"}})
    with pytest.raises(ValueError, match="runtime image"):
        render(yaml.safe_dump_all(objects), {})


def test_kserve_uses_private_digest_pinned_zero_scale_candidate():
    service = documents("kserve.yaml")[0]
    assert service["kind"] == "InferenceService"
    assert service["metadata"]["namespace"] == "kserve"
    assert service["metadata"]["labels"]["networking.knative.dev/visibility"] == (
        "cluster-local"
    )
    predictor = service["spec"]["predictor"]
    assert predictor["minReplicas"] == 0
    assert predictor["maxReplicas"] == 1
    assert predictor["imagePullSecrets"] == [{"name": "ocir-pull"}]
    container = predictor["containers"][0]
    assert container["image"] == (
        "ord.ocir.io/axn1bzjvniqc/liquiditygraph/inference@sha256:"
        "07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323"
    )
    env = {item["name"]: item["value"] for item in container["env"]}
    assert env["LG_EXPECTED_MODEL_SHA256"] == (
        "6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949"
    )
    assert container["resources"]["limits"] == {"cpu": "150m", "memory": "1Gi"}
    assert container["securityContext"]["runAsUser"] == 10001
    assert container["securityContext"]["allowPrivilegeEscalation"] is False


def test_mlflow_s3_configuration_preserves_registry_and_limits_credentials_and_egress():
    import ipaddress

    resources = documents("mlflow.yaml")
    assert not any(x["kind"] == "Secret" for x in resources)
    deployment = next(x for x in resources if x["kind"] == "Deployment")
    pod = deployment["spec"]["template"]["spec"]
    container = pod["containers"][0]
    args = container["args"]
    assert args[args.index("--backend-store-uri") + 1] == "sqlite:////data/mlflow.db"
    assert args[args.index("--artifacts-destination") + 1] == (
        "s3://liquiditygraph-mlflow-artifacts-dev/mlflow/"
    )
    assert "--serve-artifacts" in args and "--default-artifact-root" not in args
    assert any(
        v.get("persistentVolumeClaim", {}).get("claimName") == "mlflow-data"
        for v in pod["volumes"]
    )
    env = {v["name"]: v for v in container["env"]}
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        assert env[key] == {
            "name": key,
            "valueFrom": {"secretKeyRef": {"name": "mlflow-oci-s3", "key": key}},
        }
    assert env["MLFLOW_S3_ENDPOINT_URL"]["value"].startswith("https://")
    assert "MLFLOW_S3_IGNORE_TLS" not in env
    assert env["AWS_EC2_METADATA_DISABLED"]["value"] == "true"
    config = next(x for x in resources if x["kind"] == "ConfigMap")
    assert "addressing_style = path" in config["data"]["config"]
    policy = next(x for x in resources if x["kind"] == "NetworkPolicy")
    dns, https = policy["spec"]["egress"]
    assert {p["port"] for p in dns["ports"]} == {53}
    assert dns["to"][0]["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": "kube-system"
    }
    assert https["ports"] == [{"protocol": "TCP", "port": 443}]
    assert all(
        ipaddress.ip_network(x["ipBlock"]["cidr"]).prefixlen == 32 for x in https["to"]
    )
