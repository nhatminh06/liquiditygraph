"""The Airflow batch profile must preserve approved identities and CPU headroom."""

import json
from pathlib import Path

import pytest
import yaml

from scripts.oci_batch_configmaps import render
from scripts.oci_spark_batch import s3a_options


def test_batch_profile_is_bounded_and_sequential():
    rendered = render({"records": 10, "amount_total": 100, "physical_bytes": 1024})
    job = json.loads(rendered[1]["data"]["spark-job.json"])
    spark = job["spec"]["template"]["spec"]["containers"][0]
    docs = list(
        yaml.safe_load_all(Path("infra/oci/airflow-cloud-batch.yaml").read_text())
    )
    airflow = next(d for d in docs if d["kind"] == "Job")
    container = airflow["spec"]["template"]["spec"]["containers"][0]
    assert spark["resources"]["limits"]["cpu"] == "300m"
    assert container["resources"]["limits"]["cpu"] == "200m"
    assert "@sha256:" in spark["image"]
    assert spark["imagePullPolicy"] == "Never"
    assert job["spec"]["activeDeadlineSeconds"] <= 900
    assert not job["spec"]["template"]["spec"]["automountServiceAccountToken"]
    assert "spark >> trino" in rendered[1]["data"]["cloud_batch.py"]
    assert "Authorization" not in rendered[1]["data"]["reference.json"]


def test_batch_reference_must_be_independent_and_positive():
    with pytest.raises(ValueError, match="reference"):
        render({"records": True, "amount_total": 100, "physical_bytes": 1024})


def test_spark_s3a_configuration_is_complete_and_minio_compatible():
    options = s3a_options(
        {
            "LG_S3_ENDPOINT": "http://minio.lg-batch.svc:9000",
            "LG_S3_ACCESS_KEY": "access-test",
            "LG_S3_SECRET_KEY": "secret-test",
            "LG_S3_REGION": "us-east-1",
        }
    )
    assert options["spark.hadoop.fs.s3a.impl"].endswith("S3AFileSystem")
    assert options["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert options["spark.hadoop.fs.s3a.endpoint.region"] == "us-east-1"
    assert options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert options["spark.delta.logStore.s3a.impl"].endswith("S3SingleDriverLogStore")
    assert s3a_options({}) == {}
    with pytest.raises(ValueError, match="incomplete"):
        s3a_options({"LG_S3_ENDPOINT": "http://minio:9000"})


def test_minio_batch_profiles_are_private_scoped_and_use_secret_refs():
    minio_docs = list(yaml.safe_load_all(Path("infra/oci/minio.yaml").read_text()))
    pvc, service, statefulset, minio_netpol = minio_docs
    assert pvc["spec"]["resources"]["requests"]["storage"] == "150Gi"
    assert service["spec"]["type"] == "ClusterIP"
    container = statefulset["spec"]["template"]["spec"]["containers"][0]
    assert container["image"].endswith(
        "@sha256:6b79ebb3c4dfffb0c2419c602eeda71a72a8572c8797e0441b2ddd8897928e73"
    )
    assert container["resources"]["limits"] == {"cpu": "100m", "memory": "256Mi"}
    assert minio_netpol["spec"]["egress"] == []
    stage = yaml.safe_load(Path("infra/oci/minio-stage.yaml").read_text())
    stage_pod = stage["spec"]["template"]["spec"]
    assert "until mc alias set" in stage_pod["containers"][0]["args"][0]
    assert '"$attempt" -ge 15' in stage_pod["containers"][0]["args"][0]
    assert (
        stage_pod["containers"][0]["env"][0]["valueFrom"]["secretKeyRef"]["name"]
        == "minio-s3"
    )
    stage_input = next(
        volume for volume in stage_pod["volumes"] if volume["name"] == "input"
    )
    assert stage_input["persistentVolumeClaim"]["claimName"] == "oke-batch-data"
    assert "hostPath" not in stage_input


def test_oke_batch_reuses_dag_with_private_images_and_shared_csi():
    from infra.oke.render_batch import documents

    docs = documents({"records": 10000, "amount_total": 100, "physical_bytes": 1024})
    config = next(
        d
        for d in docs
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "airflow-cloud-batch"
    )
    assert "spark >> trino" in config["data"]["cloud_batch.py"]
    spark = json.loads(config["data"]["spark-job.json"])
    spark_pod = spark["spec"]["template"]["spec"]
    assert spark["spec"]["template"]["metadata"]["labels"]["app"] == "spark-batch"
    spark_container = spark_pod["containers"][0]
    assert spark_container["image"].startswith(
        "ord.ocir.io/axn1bzjvniqc/liquiditygraph/spark-runtime@sha256:"
    )
    assert spark_container["image"].endswith(
        "@sha256:63d172b3d4b08251442dc663622d36bc923326d92da2cbfd282a9e00cb70a4d7"
    )
    spark_env = {item["name"]: item for item in spark_container["env"]}
    assert spark_env["LG_S3_ENDPOINT"]["value"] == (
        "http://minio.lg-batch.svc.cluster.local:9000"
    )
    assert spark_env["LG_BATCH_INPUT"]["value"] == (
        "s3a://liquiditygraph/mii1/input/input/*.jsonl"
    )
    assert spark_env["LG_BATCH_OUTPUT"]["value"] == (
        "s3a://liquiditygraph/delta/mii1-minio-pilot"
    )
    assert spark_env["LG_BATCH_RESULT_PATH"]["value"] == (
        "/data/mii1-minio-pilot-result.json"
    )
    for name, key in (
        ("LG_S3_ACCESS_KEY", "accessKey"),
        ("LG_S3_SECRET_KEY", "secretKey"),
    ):
        assert spark_env[name]["valueFrom"]["secretKeyRef"] == {
            "name": "minio-s3",
            "key": key,
        }
    pods = [spark["spec"]["template"]["spec"]]
    pods += [
        d["spec"]["template"]["spec"]
        for d in docs
        if d["kind"] in {"Deployment", "Job"}
    ]
    for pod in pods:
        assert pod["imagePullSecrets"] == [{"name": "ocir-pull"}]
        assert pod["containers"][0]["image"].startswith("ord.ocir.io/")
        assert "@sha256:" in pod["containers"][0]["image"]
        assert pod["containers"][0]["imagePullPolicy"] != "Never"
        assert not any("hostPath" in v for v in pod["volumes"])
        assert any(
            v.get("persistentVolumeClaim", {}).get("claimName") == "oke-batch-data"
            for v in pod["volumes"]
        )


def test_s3a_runtime_uses_matching_modular_sdk_without_vulnerable_bundle(tmp_path):
    import ast

    tree = ast.parse(Path("infra/oci/spark_runtime_patch.py").read_text())
    # Exercise dependency selection without network access or runtime JAR mutations.
    tree.body = [
        node
        for node in tree.body
        if not (isinstance(node, ast.FunctionDef) and node.name == "fetch")
        and not (
            isinstance(node, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "root" for t in node.targets)
        )
    ]
    requested = []
    exec(  # noqa: S102 - execute only the trusted repository dependency selector
        compile(tree, "spark_runtime_patch.py", "exec"),
        {"root": tmp_path, "fetch": lambda *args: requested.append(args)},
    )
    assert ("org.apache.hadoop", "hadoop-aws", "3.4.2") in requested
    sdk = {
        name: version
        for group, name, version in requested
        if group == "software.amazon.awssdk"
    }
    assert {
        "s3",
        "sts",
        "kms",
        "s3-transfer-manager",
        "apache-client",
        "netty-nio-client",
    } <= sdk.keys()
    assert set(sdk.values()) == {"2.29.52"}
    assert "bundle" not in sdk and "cloudfront" not in sdk
