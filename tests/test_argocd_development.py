"""Contract tests for the explicitly excepted development installer."""

import hashlib

import pytest
import yaml

from scripts import argocd_development as install


def test_upstream_identity_is_required():
    with pytest.raises(ValueError, match="identity mismatch"):
        install.render(b"changed", ["192.0.2.1"])


@pytest.mark.parametrize(
    "destination,expected",
    [("192.0.2.1", "192.0.2.1/32"), ("192.0.2.0/24", "192.0.2.0/24")],
)
def test_development_installer_bounds_permissions_and_images(
    monkeypatch, destination, expected
):
    fixture = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "argocd-server"},
        "spec": {
            "template": {
                "spec": {
                    "containers": [{"name": "server", "image": "mutable"}],
                    "volumes": [{"name": "tmp", "emptyDir": {}}],
                }
            }
        },
    }
    raw = yaml.safe_dump(fixture).encode()
    monkeypatch.setattr(install, "UPSTREAM_SHA256", hashlib.sha256(raw).hexdigest())
    docs = install.render(raw, [destination])
    pod = docs[0]["spec"]["template"]["spec"]
    assert pod["containers"][0]["image"] == install.IMAGE
    assert pod["containers"][0]["resources"]["limits"]["memory"] == "256Mi"
    assert pod["volumes"][0]["emptyDir"]["sizeLimit"] == "128Mi"
    assert not any(d["kind"].startswith("ClusterRole") for d in docs)
    role = next(d for d in docs if d["kind"] == "Role")
    assert role["metadata"]["namespace"] == "liquiditygraph"
    assert all(
        "delete" not in r["verbs"] and "secrets" not in r["resources"]
        for r in role["rules"]
    )
    policy = next(d for d in docs if d["metadata"]["name"] == "argocd-github")
    assert policy["spec"]["egress"][0]["to"] == [{"ipBlock": {"cidr": expected}}]
