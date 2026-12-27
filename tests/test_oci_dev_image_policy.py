import datetime as dt

from scripts.oci_dev_image_policy import validate


def policy():
    return {
        "environment": "oci-educational-development",
        "expires": "2027-01-21",
        "images": [],
        "exceptions": [],
    }


def test_production_remains_strict():
    value = policy()
    value["exceptions"].append({"severity": "HIGH"})
    assert "production policy cannot contain development exceptions" in validate(
        value, production=True, today=dt.date(2026, 12, 25)
    )


def test_high_exception_requires_digest_sbom_assessment_and_mitigation():
    value = policy()
    value["exceptions"].append(
        {
            "image": "demo",
            "reference": "registry/demo:latest",
            "severity": "HIGH",
            "cve": "CVE-1",
        }
    )
    errors = validate(value, production=False, today=dt.date(2026, 12, 25))
    assert len(errors) == 4
    assert any("immutable digest" in error for error in errors)
    assert any("SBOM required" in error for error in errors)
    assert any("owner approval" in error for error in errors)


def test_critical_requires_explicit_owner_approval():
    value = policy()
    value["exceptions"].append(
        {
            "image": "demo",
            "reference": "registry/demo@sha256:" + "a" * 64,
            "sbom_sha256": "b" * 64,
            "severity": "CRITICAL",
            "cve": "CVE-2",
            "risk_assessment": "Private development endpoint, no untrusted ingress.",
            "mitigation": "NetworkPolicy limits access to namespace workloads.",
        }
    )
    assert any(
        "owner approval" in error
        for error in validate(value, production=False, today=dt.date(2026, 12, 25))
    )


def test_high_exception_requires_explicit_owner_approval():
    value = policy()
    value["exceptions"].append(
        {
            "image": "demo",
            "reference": "registry/demo@sha256:" + "a" * 64,
            "sbom_sha256": "b" * 64,
            "severity": "HIGH",
            "cve": "CVE-3",
            "risk_assessment": "Private development endpoint.",
            "mitigation": "NetworkPolicy limits access to the namespace.",
        }
    )
    assert any(
        "owner approval" in error
        for error in validate(value, production=False, today=dt.date(2026, 12, 25))
    )


def test_known_exploited_vulnerability_cannot_receive_development_exception():
    value = policy()
    value["exceptions"].append(
        {
            "image": "demo",
            "reference": "registry/demo@sha256:" + "a" * 64,
            "sbom_sha256": "b" * 64,
            "severity": "HIGH",
            "cve": "CVE-4",
            "known_exploited": True,
            "owner_approval": True,
            "risk_assessment": "Private development endpoint.",
            "mitigation": "NetworkPolicy limits access to the namespace.",
        }
    )
    assert any(
        "known-exploited" in error
        for error in validate(value, production=False, today=dt.date(2026, 12, 25))
    )


def test_expired_or_late_exception_is_rejected():
    value = policy()
    value["expires"] = "2027-01-22"
    assert validate(value, production=False, today=dt.date(2026, 12, 25))
