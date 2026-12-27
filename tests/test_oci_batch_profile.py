"""The Airflow batch profile must preserve approved identities and CPU headroom."""

import json
from pathlib import Path

import pytest
import yaml

from scripts.oci_batch_configmaps import render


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
    assert spark["image"].endswith(
        "@sha256:4e67bf68e61c3e3c68db037a2b2f858ca0e95171400135acd901ebb399656793"
    )
    assert job["spec"]["activeDeadlineSeconds"] <= 900
    assert not job["spec"]["template"]["spec"]["automountServiceAccountToken"]
    assert "spark >> trino" in rendered[1]["data"]["cloud_batch.py"]
    assert "Authorization" not in rendered[1]["data"]["reference.json"]


def test_batch_reference_must_be_independent_and_positive():
    with pytest.raises(ValueError, match="reference"):
        render({"records": True, "amount_total": 100, "physical_bytes": 1024})
