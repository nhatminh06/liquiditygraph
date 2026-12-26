"""Risk-based exception gate for immutable OCI development image candidates."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

EXPIRY = dt.date(2027, 1, 21)


def validate(policy: dict, *, production: bool, today: dt.date) -> list[str]:
    errors = []
    if production:
        if policy.get("exceptions"):
            errors.append("production policy cannot contain development exceptions")
        return errors
    if policy.get("environment") != "oci-educational-development":
        errors.append("development policy scope is invalid")
    try:
        expires = dt.date.fromisoformat(policy["expires"])
    except KeyError, ValueError:
        errors.append("exception expiry is missing or invalid")
        expires = today
    if expires > EXPIRY or expires < today:
        errors.append("exceptions must be active and expire no later than 2027-01-21")
    for image in policy.get("images", []):
        if "@sha256:" not in image.get("reference", ""):
            errors.append(f"{image.get('name', 'image')}: immutable digest required")
        if not image.get("version") or not image.get("sbom_sha256"):
            errors.append(f"{image.get('name', 'image')}: version and SBOM required")
    for exception in policy.get("exceptions", []):
        image = exception.get("image", "image")
        if "@sha256:" not in exception.get("reference", ""):
            errors.append(f"{image}: immutable digest required")
        if not exception.get("sbom_sha256"):
            errors.append(f"{image}: SBOM required")
        if exception.get("severity") in {"HIGH", "CRITICAL"} and not exception.get(
            "owner_approval"
        ):
            errors.append(
                f"{image}: {exception.get('severity')} {exception.get('cve')} requires owner approval"
            )
        if exception.get("severity") in {"CRITICAL", "HIGH"} and not (
            exception.get("risk_assessment") and exception.get("mitigation")
        ):
            errors.append(
                f"{image}: {exception.get('severity')} requires assessment and mitigation"
            )
        if exception.get("known_exploited"):
            errors.append(
                f"{image}: confirmed known-exploited {exception.get('cve')} cannot be excepted"
            )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("policy", type=Path)
    parser.add_argument("--production", action="store_true")
    args = parser.parse_args()
    policy = json.loads(args.policy.read_text())
    errors = validate(policy, production=args.production, today=dt.date.today())
    if errors:
        print("BLOCKED\n" + "\n".join(f"- {error}" for error in errors))
        return 1
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
