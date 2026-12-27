"""Offline contracts for OCI observability and the private inference gateway."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def documents(name):
    return [
        item
        for item in yaml.safe_load_all((ROOT / "infra/oci" / name).read_text())
        if item
    ]


def configmap(name):
    return next(
        item
        for item in documents("monitoring.yaml")
        if item["kind"] == "ConfigMap" and item["metadata"]["name"] == name
    )


def test_monitoring_targets_cover_application_and_flink_metrics():
    config = yaml.safe_load(
        configmap("oci-prometheus-config")["data"]["prometheus.yml"]
    )
    jobs = {job["job_name"]: job for job in config["scrape_configs"]}
    assert {
        "inference",
        "materializer",
        "flink-jobmanager",
        "flink-taskmanager",
        "kafka-exporter",
        "kubernetes-cadvisor",
    } <= set(jobs)
    assert jobs["inference"]["static_configs"][0]["targets"] == [
        "liquiditygraph-inference:8000"
    ]
    assert jobs["materializer"]["static_configs"][0]["targets"] == [
        "liquiditygraph-materializer:8082"
    ]
    cadvisor = jobs["kubernetes-cadvisor"]
    assert cadvisor["scheme"] == "https"
    assert cadvisor["bearer_token_file"].endswith("/serviceaccount/token")
    assert cadvisor["tls_config"]["ca_file"].endswith("/serviceaccount/ca.crt")
    assert any(
        rule.get("replacement") == "/api/v1/nodes/$1/proxy/metrics/cadvisor"
        for rule in cadvisor["relabel_configs"]
    )
    prom = documents("monitoring.yaml")
    assert not any(item["kind"] == "Role" for item in prom)
    assert not any(item["kind"] == "RoleBinding" for item in prom)
    deployment = next(
        item
        for item in prom
        if item["kind"] == "Deployment" and item["metadata"]["name"] == "oci-prometheus"
    )
    assert (
        deployment["spec"]["template"]["spec"]["serviceAccountName"] == "oci-prometheus"
    )
    cluster_role = next(item for item in prom if item["kind"] == "ClusterRole")
    assert cluster_role["rules"] == [
        {"apiGroups": [""], "resources": ["nodes"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["nodes/proxy"], "verbs": ["get"]},
    ]
    exporter = next(
        item
        for item in prom
        if item["kind"] == "Deployment"
        and item["metadata"]["name"] == "oci-kafka-exporter"
    )
    assert exporter["spec"]["template"]["spec"]["containers"][0]["args"] == [
        "--kafka.server=liquiditygraph-kafka:9092"
    ]
    assert any(
        item["kind"] == "Service"
        and item["metadata"]["name"] == "oci-kafka-exporter"
        and item["spec"]["type"] == "ClusterIP"
        for item in prom
    )
    exporter_egress = next(
        item
        for item in prom
        if item["kind"] == "NetworkPolicy"
        and item["metadata"]["name"] == "oci-kafka-exporter-egress"
    )
    assert exporter_egress["spec"]["policyTypes"] == ["Egress"]
    assert exporter_egress["spec"]["egress"][0]["ports"] == [
        {"protocol": "TCP", "port": 9092}
    ]
    assert (
        exporter_egress["spec"]["egress"][0]["to"][0]["podSelector"]["matchLabels"][
            "app.kubernetes.io/component"
        ]
        == "kafka"
    )


def test_grafana_dashboard_has_required_queries_and_datasource_links():
    config = configmap("oci-grafana-config")["data"]
    dashboard = json.loads(config["dashboard.json"])
    titles = {panel["title"] for panel in dashboard["panels"]}
    assert {
        "Request rate",
        "P50 latency",
        "P95 latency",
        "Prediction rate",
        "HTTP errors",
        "Container CPU",
        "Container memory",
        "Kafka consumer lag",
        "Flink metrics target health",
        "Materializer Redis availability",
    } <= titles
    expressions = " ".join(
        target["expr"] for panel in dashboard["panels"] for target in panel["targets"]
    )
    assert "histogram_quantile(0.50" in expressions
    assert "histogram_quantile(0.95" in expressions
    assert "lg_materializer_redis_available" in expressions
    datasources = yaml.safe_load(config["datasource.yaml"])["datasources"]
    assert {item["uid"] for item in datasources} >= {"prometheus", "loki", "tempo"}
    assert "trace_id" in config["datasource.yaml"]


def test_logging_tracing_has_otlp_and_bounded_retention_contracts():
    config = next(
        item
        for item in documents("logging-tracing.yaml")
        if item["kind"] == "ConfigMap"
    )["data"]
    loki = yaml.safe_load(config["loki.yaml"])
    tempo = yaml.safe_load(config["tempo.yaml"])
    assert loki["limits_config"]["retention_period"] == "24h"
    assert loki["compactor"]["retention_enabled"] is True
    assert tempo["compactor"]["compaction"]["block_retention"] == "24h"
    assert (
        tempo["distributor"]["receivers"]["otlp"]["protocols"]["http"]["endpoint"]
        == "0.0.0.0:4318"
    )
    alloy = config["alloy.river"]
    assert 'names = ["liquiditygraph"]' in alloy
    assert "stage.structured_metadata" in alloy
    assert 'loki.write"local"' in alloy.replace(" ", "")
    resources = documents("logging-tracing.yaml")
    role = next(item for item in resources if item["kind"] == "Role")
    assert role["metadata"]["name"] == "oci-alloy-log-reader"
    assert role["metadata"]["namespace"] == "liquiditygraph"
    assert {tuple(rule["resources"]) for rule in role["rules"]} == {
        ("pods",),
        ("pods/log",),
    }
    tempo_policy = next(
        item
        for item in resources
        if item["kind"] == "NetworkPolicy"
        and item["metadata"]["name"] == "oci-tempo-ingress"
    )
    assert [rule["ports"] for rule in tempo_policy["spec"]["ingress"]] == [
        [{"protocol": "TCP", "port": 4318}],
        [{"protocol": "TCP", "port": 3200}],
    ]
    loki_policy = next(
        item
        for item in resources
        if item["kind"] == "NetworkPolicy"
        and item["metadata"]["name"] == "oci-loki-ingress"
    )
    assert {
        source["podSelector"]["matchLabels"]["app"]
        for source in loki_policy["spec"]["ingress"][0]["from"]
    } == {"oci-alloy", "oci-grafana"}


def test_observability_containers_use_nonroot_restricted_security_contexts():
    deployments = [
        item
        for filename in ("monitoring.yaml", "logging-tracing.yaml", "auth-proxy.yaml")
        for item in documents(filename)
        if item["kind"] == "Deployment"
    ]
    assert len(deployments) == 7
    for deployment in deployments:
        pod_security = deployment["spec"]["template"]["spec"]["securityContext"]
        container_security = deployment["spec"]["template"]["spec"]["containers"][0][
            "securityContext"
        ]
        assert pod_security["runAsNonRoot"] is True
        assert pod_security["seccompProfile"]["type"] == "RuntimeDefault"
        if "runAsUser" in pod_security:
            assert pod_security["runAsUser"] > 0
        assert container_security["allowPrivilegeEscalation"] is False
        assert container_security["readOnlyRootFilesystem"] is True
        assert container_security["capabilities"]["drop"] == ["ALL"]


def test_private_auth_gateway_uses_secret_and_has_health_routes():
    gateway = documents("auth-proxy.yaml")
    config = gateway[0]["data"]["nginx.conf"]
    service = next(item for item in gateway if item["kind"] == "Service")
    assert 'auth_basic "LiquidityGraph"' in config
    assert "auth_basic_user_file /run/auth/htpasswd" in config
    assert "location = /healthz" in config and "location = /readyz" in config
    assert service["spec"]["type"] == "ClusterIP"
    deployment = next(item for item in gateway if item["kind"] == "Deployment")
    assert (
        deployment["spec"]["template"]["spec"]["volumes"][1]["secret"]["secretName"]
        == "oci-nginx-auth"
    )
    assert re.search(
        r"@sha256:[0-9a-f]{64}$",
        deployment["spec"]["template"]["spec"]["containers"][0]["image"],
    )
    assert "proxy_set_header traceparent $http_traceparent" in config
    for kind in ("fastcgi", "uwsgi", "scgi"):
        assert f"{kind}_temp_path /tmp/{kind};" in config


def test_independent_observability_chart_excludes_unqualified_exporter(tmp_path):
    from infra.oci.build_observability_chart import make_chart

    make_chart(tmp_path)
    resources = [
        item
        for item in yaml.safe_load_all(
            (tmp_path / "templates/components.yaml").read_text()
        )
        if item
    ]
    names = {item["metadata"]["name"] for item in resources}
    assert "oci-kafka-exporter" not in names
    assert {
        "oci-prometheus",
        "oci-grafana",
        "oci-loki",
        "oci-alloy",
        "oci-tempo",
        "oci-inference-nginx",
    } <= names
    assert {
        "oci-observability-scrape",
        "oci-inference-gateway-ingress",
        "oci-inference-tempo-egress",
    } <= names
    config = next(
        item
        for item in resources
        if item["metadata"]["name"] == "oci-prometheus-config"
    )
    jobs = yaml.safe_load(config["data"]["prometheus.yml"])["scrape_configs"]
    assert {job["job_name"] for job in jobs} == {
        "inference",
        "materializer",
        "kubernetes-cadvisor",
    }
    grafana = next(
        item
        for item in resources
        if item["kind"] == "Deployment" and item["metadata"]["name"] == "oci-grafana"
    )
    env = grafana["spec"]["template"]["spec"]["containers"][0]["env"]
    assert any(
        item.get("valueFrom", {}).get("secretKeyRef", {}).get("name")
        == "oci-grafana-admin"
        for item in env
    )
    alloy = next(
        item
        for item in resources
        if item["kind"] == "Deployment" and item["metadata"]["name"] == "oci-alloy"
    )
    mounts = alloy["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
    assert any(
        mount["name"] == "data" and mount["mountPath"] == "/var/lib/alloy"
        for mount in mounts
    )


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_kafka_exporter_is_allowed_only_to_scrape_broker():
    result = subprocess.run(
        [
            "helm",
            "template",
            "lg",
            str(ROOT / "charts/liquiditygraph"),
            "--set",
            "profile=streaming",
            "--set",
            "components.kafka=true",
            "--set",
            "storageClass=standard-rwo",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    resources = [item for item in yaml.safe_load_all(result.stdout) if item]
    policy = next(
        item
        for item in resources
        if item["kind"] == "NetworkPolicy"
        and item["metadata"]["name"] == "lg-kafka-exporter-scrape"
    )
    ingress = policy["spec"]["ingress"][0]
    assert ingress["from"][0]["podSelector"]["matchLabels"] == {
        "app": "oci-kafka-exporter"
    }
    assert ingress["ports"] == [{"protocol": "TCP", "port": 9092}]


def test_observability_images_are_pinned_to_selected_registry_digests():
    monitoring = documents("monitoring.yaml")
    logging = documents("logging-tracing.yaml")
    auth = documents("auth-proxy.yaml")
    deployments = {
        item["metadata"]["name"]: item
        for item in monitoring + logging + auth
        if item["kind"] == "Deployment"
    }
    references = {
        name: item["spec"]["template"]["spec"]["containers"][0]["image"]
        for name, item in deployments.items()
    }
    assert references == {
        "oci-prometheus": "docker.io/prom/prometheus@sha256:48b64edc324c1b4120066d9ebb27d9378568418efc2da198dfd121654756078c",
        "oci-kafka-exporter": "docker.io/danielqsj/kafka-exporter@sha256:c3e9a1ee6bdaea3f912e59d6faf2acde71264fa6182823bdd4626dd67fbc3451",
        "oci-grafana": "docker.io/grafana/grafana@sha256:7cc76953fd56a686f504fe3457bad766db2d2178285a087cb6c24c2b96502a0f",
        "oci-loki": "docker.io/grafana/loki@sha256:19f3260915dd82e345dcb98af9c9b374f44b75c987fabd39731ddce950d845a0",
        "oci-tempo": "docker.io/grafana/tempo@sha256:e9b87299373f864bcab2ec24e7c65a02569128587f7db375fd2f6d7a0cd2a745",
        "oci-alloy": "docker.io/grafana/alloy@sha256:e418e1e924e0bba727e0f3e052c6dbdbcddf9536d0d3d8aa7f171ec7a9eec900",
        "oci-inference-nginx": "docker.io/library/nginx@sha256:fce2b71d84902b403d4049ba71a7d04131a6f22e9d3229bca6bbd9e9bb367b3e",
    }
    services = [
        item for item in monitoring + logging + auth if item["kind"] == "Service"
    ]
    assert services and all(
        item["spec"].get("type", "ClusterIP") == "ClusterIP" for item in services
    )
    cpu_millicores = 0
    memory_mib = 0
    for item in deployments.values():
        limit = item["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]
        cpu_millicores += (
            int(limit["cpu"][:-1])
            if limit["cpu"].endswith("m")
            else int(float(limit["cpu"]) * 1000)
        )
        memory = limit["memory"]
        memory_mib += (
            int(memory[:-2])
            if memory.endswith("Mi")
            else int(float(memory[:-2]) * 1024)
        )
    assert cpu_millicores == 1200
    assert 4600 + cpu_millicores <= 6000
    assert memory_mib == 3072
    assert 8768 + memory_mib <= 24 * 1024


@pytest.mark.skipif(not shutil.which("helm"), reason="Helm is not installed")
def test_chart_can_configure_private_tempo_otlp_endpoint():
    result = subprocess.run(
        [
            "helm",
            "template",
            "lg",
            str(ROOT / "charts/liquiditygraph"),
            "--set",
            "profile=inference",
            "--set",
            "components.inference=true",
            "--set",
            f"app.modelSha256={'a' * 64}",
            "--set",
            "app.otelTracesEndpoint=http://oci-tempo:4318/v1/traces",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    resources = [item for item in yaml.safe_load_all(result.stdout) if item]
    pod = next(item for item in resources if item["kind"] == "Deployment")
    env = pod["spec"]["template"]["spec"]["containers"][0]["env"]
    assert {item["name"]: item["value"] for item in env if "value" in item}[
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
    ] == "http://oci-tempo:4318/v1/traces"
    assert not pod["spec"]["template"]["metadata"].get("annotations")
    tempo_egress = next(
        item
        for item in resources
        if item["kind"] == "NetworkPolicy"
        and item["metadata"]["name"] == "lg-tempo-otlp-egress"
    )
    assert tempo_egress["spec"]["egress"][0]["ports"] == [
        {"protocol": "TCP", "port": 4318}
    ]


def test_oke_chart_uses_verified_registry_mapping(tmp_path):
    from infra.oci.build_observability_chart import make_chart

    names = {
        "oci-prometheus",
        "oci-grafana",
        "oci-loki",
        "oci-tempo",
        "oci-alloy",
        "oci-inference-nginx",
    }
    images = {
        name: "ord.ocir.io/test/" + name + "@sha256:" + "a" * 64 for name in names
    }
    make_chart(tmp_path, images=images, pull_secret="ocir-pull")
    docs = list(
        yaml.safe_load_all((tmp_path / "templates/components.yaml").read_text())
    )
    deployed = [d for d in docs if d and d["kind"] == "Deployment"]
    assert {d["metadata"]["name"] for d in deployed} == names
    for item in deployed:
        pod = item["spec"]["template"]["spec"]
        assert pod["imagePullSecrets"] == [{"name": "ocir-pull"}]
        assert pod["containers"][0]["image"] == images[item["metadata"]["name"]]
        if item["metadata"]["name"] == "oci-grafana":
            env = {e["name"]: e.get("value") for e in pod["containers"][0]["env"]}
            assert env["GF_PLUGINS_PREINSTALL_DISABLED"] == "true"
            assert env["GF_PLUGINS_PLUGIN_ADMIN_ENABLED"] == "false"


def test_oke_grafana_installs_only_checksum_qualified_plugin(tmp_path):
    from infra.oci.build_observability_chart import make_chart

    names = {
        "oci-prometheus",
        "oci-grafana",
        "oci-loki",
        "oci-tempo",
        "oci-alloy",
        "oci-inference-nginx",
    }
    image = "ord.ocir.io/test/inference@sha256:" + "b" * 64
    images = {
        name: "ord.ocir.io/test/" + name + "@sha256:" + "a" * 64 for name in names
    }
    make_chart(
        tmp_path, images=images, pull_secret="ocir-pull", grafana_plugin_image=image
    )
    docs = list(
        yaml.safe_load_all((tmp_path / "templates/components.yaml").read_text())
    )
    pod = next(
        d
        for d in docs
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "oci-grafana"
    )["spec"]["template"]["spec"]
    assert len(pod["initContainers"]) == 1
    assert pod["initContainers"][0]["image"] == image
    assert pod["initContainers"][0]["resources"]["limits"] == {
        "cpu": "100m",
        "memory": "256Mi",
    }
    plugin = next(
        v
        for v in pod["containers"][0]["volumeMounts"]
        if v["name"] == "qualified-plugin"
    )
    assert plugin["readOnly"] is True
    config = next(
        d
        for d in docs
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "oke-grafana-plugin"
    )
    assert (
        "e4a7abf4b3a6fc56bfae0dce56868941555b7107376ac516644d45df6aa5e60f"
        in config["data"]["install.py"]
    )
