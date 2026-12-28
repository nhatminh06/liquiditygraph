"""Reuse the accepted sequential batch workflow with new OKE CSI storage."""

import argparse
import json
from pathlib import Path

import yaml

from scripts.oci_batch_configmaps import render

ROOT = Path(__file__).resolve().parents[2]
DIGESTS = {
    "spark": "63d172b3d4b08251442dc663622d36bc923326d92da2cbfd282a9e00cb70a4d7",
    "trino": "1be1106f05bc7eb121603b651938d4566f5368a8e508ab2c0c305f748a29e4e9",
    "airflow": "29352de5c07c02c7bb9c490c6f738cb62d5f05fdf4fd7486754e3a3fd5c91fd9",
}
REPOSITORIES = {"spark": "spark-runtime", "trino": "trino", "airflow": "airflow"}


def adapt_pod(pod, component):
    pod["imagePullSecrets"] = [{"name": "ocir-pull"}]
    pod["securityContext"]["fsGroup"] = 10001
    pod["securityContext"]["fsGroupChangePolicy"] = "OnRootMismatch"
    container = pod["containers"][0]
    container["image"] = (
        f"ord.ocir.io/axn1bzjvniqc/liquiditygraph/"
        f"{REPOSITORIES[component]}@sha256:{DIGESTS[component]}"
    )
    container["imagePullPolicy"] = "IfNotPresent"
    if component == "spark":
        container["env"] = [
            {
                "name": "LG_S3_ENDPOINT",
                "value": "http://minio.lg-batch.svc.cluster.local:9000",
            },
            {
                "name": "LG_S3_ACCESS_KEY",
                "valueFrom": {"secretKeyRef": {"name": "minio-s3", "key": "accessKey"}},
            },
            {
                "name": "LG_S3_SECRET_KEY",
                "valueFrom": {"secretKeyRef": {"name": "minio-s3", "key": "secretKey"}},
            },
            {"name": "LG_S3_REGION", "value": "us-east-1"},
            {
                "name": "LG_BATCH_INPUT",
                "value": "s3a://liquiditygraph/mii1/input/input/*.jsonl",
            },
            {
                "name": "LG_BATCH_OUTPUT",
                "value": "s3a://liquiditygraph/delta/mii1-minio-pilot",
            },
            {
                "name": "LG_BATCH_RESULT_PATH",
                "value": "/data/mii1-minio-pilot-result.json",
            },
        ]
    for volume in pod["volumes"]:
        if "hostPath" not in volume:
            continue
        name = volume["name"]
        volume.pop("hostPath")
        volume["persistentVolumeClaim"] = {"claimName": "oke-batch-data"}
        mount = next(v for v in container["volumeMounts"] if v["name"] == name)
        mount["subPath"] = "input" if name == "input" else "output"


def documents(reference):
    configmaps = render(reference)
    spark = json.loads(configmaps[1]["data"]["spark-job.json"])
    adapt_pod(spark["spec"]["template"]["spec"], "spark")
    configmaps[1]["data"]["spark-job.json"] = json.dumps(spark)
    trino = list(yaml.safe_load_all((ROOT / "infra/oci/trino-delta.yaml").read_text()))
    deployment = next(d for d in trino if d["kind"] == "Deployment")
    adapt_pod(deployment["spec"]["template"]["spec"], "trino")
    airflow = list(
        yaml.safe_load_all((ROOT / "infra/oci/airflow-cloud-batch.yaml").read_text())
    )
    job = next(d for d in airflow if d["kind"] == "Job")
    adapt_pod(job["spec"]["template"]["spec"], "airflow")
    return [
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "lg-batch"}},
        {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "oke-batch-data", "namespace": "lg-batch"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "liquiditygraph-retain",
                "resources": {"requests": {"storage": "50Gi"}},
            },
        },
        *configmaps,
        *trino,
        *airflow,
    ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("reference", type=Path)
    args = parser.parse_args()
    print(
        yaml.safe_dump_all(
            documents(json.loads(args.reference.read_text())), sort_keys=False
        )
    )
