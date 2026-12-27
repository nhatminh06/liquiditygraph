"""Reuse the accepted sequential batch workflow with new OKE CSI storage."""

import argparse
import json
from pathlib import Path

import yaml

from scripts.oci_batch_configmaps import render

ROOT = Path(__file__).resolve().parents[2]
DIGESTS = {
    "spark": "4e67bf68e61c3e3c68db037a2b2f858ca0e95171400135acd901ebb399656793",
    "trino": "1be1106f05bc7eb121603b651938d4566f5368a8e508ab2c0c305f748a29e4e9",
    "airflow": "29352de5c07c02c7bb9c490c6f738cb62d5f05fdf4fd7486754e3a3fd5c91fd9",
}


def adapt_pod(pod, component):
    pod["imagePullSecrets"] = [{"name": "ocir-pull"}]
    pod["securityContext"]["fsGroup"] = 10001
    pod["securityContext"]["fsGroupChangePolicy"] = "OnRootMismatch"
    container = pod["containers"][0]
    container["image"] = (
        f"ord.ocir.io/axn1bzjvniqc/liquiditygraph/{component}@sha256:{DIGESTS[component]}"
    )
    container["imagePullPolicy"] = "IfNotPresent"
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
