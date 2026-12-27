"""Render script ConfigMaps for the finite, owner-approved OCI batch qualification."""

import argparse
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def render(reference):
    if not all(
        type(reference.get(key)) is int and reference[key] > 0
        for key in ("records", "amount_total", "physical_bytes")
    ):
        raise ValueError("independently verified positive batch reference required")
    job = yaml.safe_load((ROOT / "infra/oci/spark-batch.yaml").read_text())
    scripts = {
        "oci_airflow.py": "scripts/oci_airflow.py",
        "airflow_batch_task.py": "scripts/oci_airflow_batch_task.py",
        "cloud_batch.py": "orchestration/dags/cloud_batch.py",
    }
    data = {key: (ROOT / path).read_text() for key, path in scripts.items()}
    data.update(
        {"spark-job.json": json.dumps(job), "reference.json": json.dumps(reference)}
    )
    return [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "spark-batch-runner", "namespace": "lg-batch"},
            "data": {
                "spark_batch.py": (ROOT / "scripts/oci_spark_batch.py").read_text()
            },
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "airflow-cloud-batch", "namespace": "lg-batch"},
            "data": data,
        },
    ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    args = parser.parse_args()
    print(
        yaml.safe_dump_all(
            render(json.loads(args.reference.read_text())), sort_keys=False
        )
    )
