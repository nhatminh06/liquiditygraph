"""Validate rendered chart resources against pinned local Kubernetes schemas."""

import json
import subprocess
import tempfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / ".build/kubeconform-schemas"
VALIDATOR = ROOT / ".build/kubeconform/kubeconform"
KINDS = {
    ("apps/v1", "Deployment"): "deployment-apps-v1.json",
    ("apps/v1", "StatefulSet"): "statefulset-apps-v1.json",
    ("batch/v1", "Job"): "job-batch-v1.json",
    ("networking.k8s.io/v1", "NetworkPolicy"): "networkpolicy-networking-v1.json",
    ("v1", "PersistentVolumeClaim"): "persistentvolumeclaim-v1.json",
    ("v1", "Service"): "service-v1.json",
    ("v1", "ServiceAccount"): "serviceaccount-v1.json",
}


def run(*args: str) -> str:
    return subprocess.run(
        args, cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout


def main() -> None:
    if not VALIDATOR.is_file() or any(
        not (SCHEMAS / name).is_file() for name in KINDS.values()
    ):
        raise SystemExit(
            "pinned local kubeconform and seven schemas are required in .build"
        )
    render_args = ["helm", "template", "lg", "charts/liquiditygraph"]
    fixtures = {
        "none": [],
        "streaming": [],
        "ml-lifecycle": [],
        "historical-batch": [],
        "inference": [],
        "streaming-enabled": [
            "--set",
            "components.kafka=true",
            "--set",
            "components.flink=true",
            "--set",
            "components.redis=true",
            "--set",
            "storageClass=standard-rwo",
            "--set",
            "flinkStorageClass=example-rwx",
            "--set",
            "redis.secretName=redis-auth",
            "--set",
            "flink.simulations=trial1000",
            *[
                item
                for component, letter in (
                    ("kafka", "a"),
                    ("flink", "b"),
                    ("redis", "c"),
                )
                for item in (
                    "--set",
                    f"images.{component}=registry.example.invalid/{component}@sha256:{letter * 64}",
                )
            ],
        ],
        "application-enabled": [
            "--set",
            "components.kafka=true",
            "--set",
            "components.flink=true",
            "--set",
            "components.redis=true",
            "--set",
            "components.materializer=true",
            "--set",
            "components.inference=false",
            "--set",
            "components.producer=true",
            "--set",
            "storageClass=standard-rwo",
            "--set",
            "flink.localCheckpoint=true",
            "--set",
            "flink.simulations=trial",
            "--set",
            "redis.secretName=redis-auth",
            "--set",
            "app.materializerSecretName=materializer-client",
            "--set",
            "app.inferenceSecretName=inference-client",
            "--set",
            "app.modelSha256=" + "d" * 64,
            "--set",
            "app.simulation=trial",
            "--set",
            "app.start=2026-12-25T00:00:00Z",
            *[
                item
                for component, letter in (
                    ("kafka", "a"),
                    ("flink", "b"),
                    ("redis", "c"),
                    ("application", "d"),
                )
                for item in (
                    "--set",
                    f"images.{component}=registry.example.invalid/{component}@sha256:{letter * 64}",
                )
            ],
        ],
    }
    total = 0
    service_fixture = None
    with tempfile.TemporaryDirectory() as directory:
        strict_dir = Path(directory) / "schemas"
        strict_dir.mkdir()

        def close_objects(node: object) -> None:
            if isinstance(node, dict):
                if (
                    (
                        node.get("type") == "object"
                        or isinstance(node.get("type"), list)
                        and "object" in node["type"]
                    )
                    and "properties" in node
                    and "additionalProperties" not in node
                ):
                    node["additionalProperties"] = False
                for child in node.values():
                    close_objects(child)
            elif isinstance(node, list):
                for child in node:
                    close_objects(child)

        for schema in KINDS.values():
            data = json.loads((SCHEMAS / schema).read_text())
            close_objects(data)
            (strict_dir / schema).write_text(json.dumps(data))
        for profile, extra in fixtures.items():
            active = "streaming" if profile.endswith("-enabled") else profile
            rendered = run(*render_args, "--set", f"profile={active}", *extra)
            docs = [d for d in yaml.safe_load_all(rendered) if d]
            for (api, kind), schema in KINDS.items():
                selected = [
                    d for d in docs if (d["apiVersion"], d["kind"]) == (api, kind)
                ]
                if not selected:
                    continue
                target = Path(directory) / f"{profile}-{kind}.yaml"
                target.write_text(yaml.safe_dump_all(selected))
                if kind == "Service":
                    service_fixture = selected[0]
                output = run(
                    str(VALIDATOR),
                    "-strict",
                    "-summary",
                    "-kubernetes-version",
                    "1.35.0",
                    "-schema-location",
                    (strict_dir / schema).as_uri(),
                    str(target),
                )
                print(output.strip())
                total += len(selected)
            if len(docs) != sum(
                1 for d in docs if (d["apiVersion"], d["kind"]) in KINDS
            ):
                raise SystemExit("unmapped Kubernetes kind")
        if service_fixture is None:
            raise SystemExit("missing Service negative-test fixture")
        for label, body in (
            (
                "invalid",
                {
                    **service_fixture,
                    "spec": {**service_fixture["spec"], "invalidField": True},
                },
            ),
            ("duplicate", None),
        ):
            target = Path(directory) / f"{label}.yaml"
            text = yaml.safe_dump(body if body is not None else service_fixture)
            if label == "duplicate":
                text += "kind: Service\n"
            target.write_text(text)
            result = subprocess.run(
                [
                    str(VALIDATOR),
                    "-strict",
                    "-schema-location",
                    (strict_dir / KINDS[("v1", "Service")]).as_uri(),
                    str(target),
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            if result.returncode == 0:
                raise SystemExit(f"{label} manifest was accepted")
            print(f"Rejected {label} manifest")
    print(f"Validated {total} resources across {len(fixtures)} renders")


if __name__ == "__main__":
    main()
