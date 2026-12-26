"""Owner-approved OCI resource ceiling for a rendered workload profile."""

import pytest

from scripts.oci_resource_budget import check


def workload(cpu, memory):
    return f"""apiVersion: apps/v1
kind: Deployment
metadata:
  name: inference
spec:
  template:
    spec:
      containers:
      - resources:
          limits:
            cpu: {cpu}
            memory: {memory}
"""


def test_approved_oci_ceiling():
    assert check(workload("6", "24Gi")) == (6000, 24576)
    with pytest.raises(ValueError, match="exceed budget"):
        check(workload("6001m", "24Gi"))
    with pytest.raises(ValueError, match="exceed budget"):
        check(workload("6", "24577Mi"))


def test_hpa_maximum_replicas_count_toward_ceiling():
    hpa = """---
kind: HorizontalPodAutoscaler
spec:
  scaleTargetRef:
    name: inference
  maxReplicas: 2
"""
    assert check(workload("2500m", "10Gi") + hpa) == (5000, 20480)
    with pytest.raises(ValueError, match="exceed budget"):
        check(workload("3500m", "10Gi") + hpa)
