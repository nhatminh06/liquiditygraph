"""Offline Helm activation and manifest contracts; no cluster contact."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1] / "charts/liquiditygraph"
IMAGE = "registry.example.invalid/test@sha256:" + "a" * 64


def render(*values: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["helm", "template", "lg", str(CHART), *values],
        capture_output=True,
        text=True,
        check=False,
    )


def set_value(key: str, value: str) -> tuple[str, str]:
    return ("--set", f"{key}={value}")


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_inference_hpa_is_bounded():
    base = (
        *set_value("profile", "inference"),
        *set_value("components.inference", "true"),
        *set_value("app.modelSha256", "a" * 64),
        *set_value("autoscaling.inference.enabled", "true"),
    )
    result = render(*base)
    assert result.returncode == 0, result.stderr
    hpa = next(
        item
        for item in yaml.safe_load_all(result.stdout)
        if item and item["kind"] == "HorizontalPodAutoscaler"
    )
    assert hpa["spec"]["maxReplicas"] == 2
    assert hpa["spec"]["metrics"][0]["resource"]["name"] == "cpu"
    assert (
        render(*base, *set_value("autoscaling.inference.maxReplicas", "3")).returncode
        != 0
    )


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_profiles_render_empty_until_explicit_activation():
    for profile in (
        "none",
        "streaming",
        "ml-lifecycle",
        "historical-batch",
    ):
        result = render(*set_value("profile", profile))
        assert result.returncode == 0, result.stderr
        assert not list(yaml.safe_load_all(result.stdout))


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_unqualified_and_incomplete_activation_fails_closed():
    for component in (
        "airflow",
        "mlflow",
        "minio",
        "spark",
        "trino",
    ):
        result = render(
            *set_value("profile", "streaming"),
            *set_value(f"components.{component}", "true"),
        )
        assert result.returncode != 0
        assert "blocked" in result.stderr
    for component in ("materializer", "producer"):
        result = render(
            *set_value("images.application", ""),
            *set_value("profile", "streaming"),
            *set_value(f"components.{component}", "true"),
        )
        assert result.returncode != 0
        assert "application requires" in result.stderr
    for values in (
        ("components.kafka", "true"),
        ("components.flink", "true"),
        ("components.redis", "true"),
    ):
        result = render(*set_value("profile", "streaming"), *set_value(*values))
        assert result.returncode != 0
    assert render(*set_value("profile", "bogus")).returncode != 0


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_streaming_contracts():
    args = (
        *set_value("profile", "streaming"),
        *set_value("components.kafka", "true"),
        *set_value("components.flink", "true"),
        *set_value("components.redis", "true"),
        *set_value("storageClass", "standard-rwo"),
        *set_value("flinkStorageClass", "qualified-rwx"),
        *set_value("images.kafka", IMAGE),
        *set_value("images.flink", IMAGE),
        *set_value("images.redis", IMAGE),
        *set_value("redis.secretName", "external-redis-config"),
        *set_value("app.simulation", "simulation-2"),
    )
    result = render(*args)
    assert result.returncode == 0, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    assert len(docs) == 17
    assert {d["kind"] for d in docs} == {
        "ServiceAccount",
        "Service",
        "StatefulSet",
        "Deployment",
        "Job",
        "PersistentVolumeClaim",
        "NetworkPolicy",
    }
    for doc in docs:
        assert doc["metadata"]["name"].startswith("lg-")
        if doc["kind"] == "Service":
            assert doc["spec"].get("type", "ClusterIP") == "ClusterIP"
            assert any(
                all(
                    pod["spec"]["selector"]["matchLabels"].get(k) == v
                    for k, v in doc["spec"]["selector"].items()
                )
                for pod in docs
                if pod["kind"] in {"StatefulSet", "Deployment"}
            )
        if doc["kind"] in {"StatefulSet", "Deployment", "Job"}:
            spec = doc["spec"]["template"]["spec"]
            assert spec["automountServiceAccountToken"] is False
            assert spec["imagePullSecrets"] == [{"name": "ghcr-pull"}]
            for container in spec["containers"]:
                assert container["image"] == IMAGE
                assert container["resources"]["requests"]
                assert container["resources"]["limits"]
                assert container["securityContext"]["runAsNonRoot"] is True
                assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
    text = result.stdout
    flink_job = next(d for d in docs if d["kind"] == "Job")
    assert (
        flink_job["spec"]["template"]["spec"]["containers"][0]["args"][-1]
        == "simulation-2"
    )
    expected_ids = {
        "kafka": "aca2f35d81fce1c73284b398e25e277743a20d01f43448330ecae3ed7c99fceb",
        "redis": "301f882cecf327067e27bcb0057198772b91c9cdcb6d37d6971deebee5bea097",
        "flink-jm": "5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68",
        "flink-tm": "5832d56d3fadb97f0be034ab5bf61a8147cdb6bff66a9c8aa4432101776ced68",
    }
    for doc in docs:
        if doc["kind"] in {"StatefulSet", "Deployment"}:
            component = doc["spec"]["template"]["metadata"]["labels"][
                "app.kubernetes.io/component"
            ]
            assert (
                doc["spec"]["template"]["metadata"]["annotations"][
                    "liquiditygraph.io/qualified-local-image-id"
                ]
                == "sha256:" + expected_ids[component]
            )
    claims = [d for d in docs if d["kind"] == "PersistentVolumeClaim"]
    claims.extend(
        claim
        for d in docs
        if d["kind"] == "StatefulSet"
        for claim in d["spec"]["volumeClaimTemplates"]
    )
    assert sorted(c["spec"]["resources"]["requests"]["storage"] for c in claims) == [
        "1Gi",
        "5Gi",
        "5Gi",
    ]
    assert "external-redis-config" in text
    assert "qualified-rwx" in text
    assert "kind: Secret" not in text
    assert "LoadBalancer" not in text
    assert "password" not in text.lower()


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_application_workloads_are_gated_and_private():
    base = (
        *set_value("profile", "streaming"),
        *set_value("storageClass", "standard"),
        *set_value("images.kafka", IMAGE),
        *set_value("images.redis", IMAGE),
        *set_value("images.application", IMAGE),
        *set_value("components.kafka", "true"),
        *set_value("components.redis", "true"),
        *set_value("redis.secretName", "redis-config"),
    )
    for component in ("materializer", "producer"):
        assert (
            render(*base, *set_value(f"components.{component}", "true")).returncode != 0
        )
    result = render(
        *base,
        *set_value("components.materializer", "true"),
        *set_value("components.producer", "true"),
        *set_value("app.materializerSecretName", "materializer-client"),
        *set_value("app.inferenceSecretName", "inference-client"),
        *set_value("app.modelSha256", "a" * 64),
        *set_value("app.simulation", "trial"),
        *set_value("app.start", "2026-12-25T00:00:00Z"),
    )
    assert result.returncode == 0, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    workloads = [d for d in docs if d["kind"] in {"Deployment", "Job"}]
    assert {d["metadata"]["name"] for d in workloads} >= {
        "lg-materializer",
        "lg-producer",
    }
    for workload in workloads:
        if workload["metadata"]["name"] not in {
            "lg-materializer",
            "lg-producer",
        }:
            continue
        pod = workload["spec"]["template"]["spec"]
        assert pod["automountServiceAccountToken"] is False
        assert all(
            c["securityContext"]["readOnlyRootFilesystem"] for c in pod["containers"]
        )
        assert all(c["resources"]["limits"]["memory"] for c in pod["containers"])
        if workload["metadata"]["name"] == "lg-materializer":
            init = pod["initContainers"][0]
            assert init["args"][-2:] == ["--simulation", "trial"]
            args = pod["containers"][0]["args"]
            assert args[-2:] == ["--simulation", "trial"]
        else:
            assert "--simulation" in pod["containers"][0]["args"]
            assert (
                pod["containers"][0]["args"][
                    pod["containers"][0]["args"].index("--simulation") + 1
                ]
                == "trial"
            )
    assert "kind: Secret" not in result.stdout


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_direct_inference_has_namespace_network_policy():
    result = render(
        *set_value("profile", "inference"),
        *set_value("components.inference", "true"),
        *set_value("images.application", IMAGE),
        *set_value("app.modelSha256", "a" * 64),
    )
    assert result.returncode == 0, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    assert sum(d["kind"] == "NetworkPolicy" for d in docs) == 3
    assert not any(d["kind"] == "Secret" for d in docs)
    pod = next(d for d in docs if d["kind"] == "Deployment")["spec"]["template"]["spec"]
    assert pod["imagePullSecrets"] == [{"name": "ghcr-pull"}]
    assert pod["containers"][0]["image"] == IMAGE
    assert "LG_ONLINE_CONFIG" not in result.stdout
    assert (
        render(
            *set_value("profile", "streaming"),
            *set_value("components.inference", "true"),
            *set_value("images.application", IMAGE),
            *set_value("app.modelSha256", "a" * 64),
        ).returncode
        == 0
    )


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_single_node_checkpoint_and_peak_memory_budget():
    values = (
        *set_value("profile", "streaming"),
        *set_value("storageClass", "standard"),
        *set_value("flink.localCheckpoint", "true"),
        *set_value("redis.secretName", "redis-config"),
        *set_value("app.materializerSecretName", "materializer-client"),
        *set_value("app.inferenceSecretName", "inference-client"),
        *set_value("app.modelSha256", "a" * 64),
        *set_value("app.simulation", "trial"),
        *set_value("app.start", "2026-12-25T00:00:00Z"),
        *(
            x
            for component in (
                "kafka",
                "flink",
                "redis",
                "materializer",
                "producer",
            )
            for x in set_value(f"components.{component}", "true")
        ),
        *(
            x
            for image in ("kafka", "flink", "redis", "application")
            for x in set_value(f"images.{image}", IMAGE)
        ),
    )
    result = render(*values)
    assert result.returncode == 0, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    claim = next(d for d in docs if d["kind"] == "PersistentVolumeClaim")
    assert claim["spec"]["accessModes"] == ["ReadWriteOnce"]
    workloads = [d for d in docs if d["kind"] in {"Deployment", "StatefulSet", "Job"}]
    total = 0
    for workload in workloads:
        for container in workload["spec"]["template"]["spec"]["containers"]:
            memory = container["resources"]["limits"]["memory"]
            total += int(memory[:-2]) * (1024 if memory.endswith("Gi") else 1)
    assert total <= 7 * 1024


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
@pytest.mark.parametrize("simulation", ["", "*", "a/b", "a,b", "x" * 129])
def test_streaming_rejects_missing_or_malformed_shared_simulation(simulation):
    result = render(
        *set_value("profile", "streaming"),
        *set_value("components.kafka", "true"),
        *set_value("components.flink", "true"),
        *set_value("storageClass", "standard"),
        *set_value("flink.localCheckpoint", "true"),
        *set_value("images.kafka", IMAGE),
        *set_value("images.flink", IMAGE),
        *set_value("app.simulation", simulation),
    )
    assert result.returncode != 0


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_legacy_flink_simulations_override_is_rejected_by_schema():
    result = render(
        *set_value("profile", "streaming"),
        *set_value("components.kafka", "true"),
        *set_value("components.flink", "true"),
        *set_value("storageClass", "standard"),
        *set_value("flink.localCheckpoint", "true"),
        *set_value("images.kafka", IMAGE),
        *set_value("images.flink", IMAGE),
        *set_value("flink.simulations", "r4trial"),
        *set_value("app.simulation", "r4trial"),
    )
    assert result.returncode != 0


@pytest.mark.parametrize("enabled", [True, False])
def test_online_inference_configuration_changes_existing_api_behavior(enabled):
    result = render(
        *set_value("profile", "streaming"),
        *set_value("components.inference", "true"),
        *set_value("components.redis", "true"),
        *set_value("images.application", IMAGE),
        *set_value("images.redis", IMAGE),
        *set_value("redis.secretName", "redis-config"),
        *set_value("storageClass", "standard"),
        *set_value("app.modelSha256", "a" * 64),
        *set_value("app.inferenceSecretName", "client-config"),
        *set_value("app.onlineInference", str(enabled).lower()),
        *set_value("app.simulation", "simulation-2" if enabled else ""),
    )
    assert result.returncode == 0, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    pod = next(d for d in docs if d["kind"] == "Deployment")["spec"]["template"]["spec"]
    env = {e["name"]: e["value"] for e in pod["containers"][0]["env"]}
    assert ("LG_ONLINE_CONFIG" in env) is enabled
    assert env.get("LG_SIMULATION_ID") == ("simulation-2" if enabled else None)
    assert env["LG_REGISTRY"] == "bundle"
    assert env["LG_EXPECTED_MODEL_SHA256"] == "a" * 64


def test_oke_values_preserve_qualified_images_and_csi_contracts():
    result = render(
        "--values",
        str(CHART / "values-oke.yaml"),
        *set_value("app.simulation", "oke-contract-check"),
        *set_value("components.producer", "true"),
        *set_value("app.start", "2026-12-27T00:00:00Z"),
    )
    assert result.returncode == 0, result.stderr
    resources = [r for r in yaml.safe_load_all(result.stdout) if r]
    claims = [r for r in resources if r["kind"] == "PersistentVolumeClaim"]
    for resource in resources:
        if resource["kind"] in {"Deployment", "StatefulSet", "Job"}:
            pod = resource["spec"]["template"]["spec"]
            assert pod["imagePullSecrets"] == [{"name": "ocir-pull"}]
            for container in pod["containers"] + pod.get("initContainers", []):
                assert container["image"].startswith("ord.ocir.io/")
            if resource["kind"] == "StatefulSet":
                claims.extend(resource["spec"]["volumeClaimTemplates"])
            if resource["metadata"]["name"] == "lg-inference":
                assert pod["containers"][0]["image"].endswith(
                    "@sha256:07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323"
                )
            if resource["metadata"]["name"] in {"lg-materializer", "lg-producer"}:
                assert pod["containers"][0]["image"].endswith(
                    "@sha256:5a19a95ac5c74e16f3a5933a51cc3cbe2deb62cc3297751b3258ebec5cb3b91d"
                )
    assert len(claims) == 3
    assert all(c["spec"]["accessModes"] == ["ReadWriteOnce"] for c in claims)
    assert all(c["spec"]["storageClassName"] == "liquiditygraph-retain" for c in claims)
    assert all(c["spec"]["resources"]["requests"]["storage"] == "50Gi" for c in claims)
    kafka = next(
        r
        for r in resources
        if r["kind"] == "StatefulSet" and r["metadata"]["name"] == "lg-kafka"
    )
    env = {
        v["name"]: v["value"]
        for v in kafka["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    assert env["KAFKA_LOG_DIRS"] == "/var/lib/kafka/data/broker"
    assert "PrometheusReporterFactory" not in result.stdout
    assert "state.checkpoints.dir: file:///state/checkpoints" in result.stdout
    assert "ghcr-pull" not in result.stdout
    assert "oci-tempo.liquiditygraph.svc.cluster.local:4318/v1/traces" in result.stdout
    assert (
        render(
            "--values",
            str(CHART / "values-oke.yaml"),
            *set_value("app.simulation", "oke-contract-check"),
            *set_value("images.inference", "unqualified:latest"),
        ).returncode
        != 0
    )
    assert (
        render(
            "--values",
            str(CHART / "values-oke.yaml"),
            *set_value("app.simulation", "oke-contract-check"),
            *set_value("kafka.dataSubdirectory", "../escape"),
        ).returncode
        != 0
    )
