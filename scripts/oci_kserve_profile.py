"""Render the approved OCI sequential serving profile from official saved manifests."""

import json
import pathlib

import yaml

root = pathlib.Path(".build/final-three")
refs = {
    "cert-manager-cainjector": "quay.io/jetstack/cert-manager-cainjector@sha256:bdadc8b553f396f148ad62586b573f8faf47a1e4fc4891114374e1ac387aa7ca",
    "cert-manager-controller": "quay.io/jetstack/cert-manager-controller@sha256:cf1702d844d598bb53e8a4dd4effe4f841b3794859283f82fb8f450dd0e46802",
    "cert-manager-webhook": "quay.io/jetstack/cert-manager-webhook@sha256:22153db422d5069ee492b77d62891e4b8b9ab9dd11f18eaee0ff24d4af89ee5b",
    "envoy": "envoyproxy/envoy@sha256:7765ad61185fca9c9a770c9e2cad640d085d708ae9c22f3741345e88331472a4",
    "kourier-controller": "gcr.io/knative-releases/knative.dev/net-kourier/cmd/kourier@sha256:e5515379fa35ebf9243a82b61e7dd5661e6233a8018425491bb2a9bf1a0edc25",
    "kube-rbac-proxy": "quay.io/brancz/kube-rbac-proxy@sha256:c280684dd23793fb2f287d1f4efc84b7800b3e01205d770b98694827bfe514cb",
    "serving-activator": "gcr.io/knative-releases/knative.dev/serving/cmd/activator@sha256:61a41dc3d580efc83a73a0381e031f6916fba814e1951fed1a893d6cf476ea53",
    "serving-autoscaler": "gcr.io/knative-releases/knative.dev/serving/cmd/autoscaler@sha256:10f75d7bf09a65ec91a6be245f29c88820575b7f5bea80b1fa57f0f1c7e1a204",
    "serving-controller": "gcr.io/knative-releases/knative.dev/serving/cmd/controller@sha256:3754d18fc6b70edd5c365f293ce43c2b12fecbe4c804aeae2bcfc2fecd3e8a27",
    "serving-queue": "gcr.io/knative-releases/knative.dev/serving/cmd/queue@sha256:1d87a7cb2d4dc2b67b2190a11fb9f262957974a66f9bb535890652e5b9b70038",
    "serving-webhook": "gcr.io/knative-releases/knative.dev/serving/cmd/webhook@sha256:44b877297216c9bf9b036fcf4aa17b24dedca2befc1e68e2cc96175a28409594",
}
for source, target in [
    ("cert-manager-v1.22.0.yaml", "cert-pinned.yaml"),
    ("serving-core-v1.24.2.yaml", "serving-pinned.yaml"),
    ("kourier-v1.24.2.yaml", "kourier-pinned.yaml"),
    ("../oci-fasttrack-phase2/kserve-render.yaml", "kserve-pinned.yaml"),
]:
    docs = list(yaml.safe_load_all((root / source).read_text()))
    out = []
    for d in docs:
        if not d:
            continue
        if d.get("kind") == "ClusterStorageContainer":
            continue
        if d.get("kind") == "Service" and d.get("spec", {}).get("type") in [
            "LoadBalancer",
            "NodePort",
        ]:
            d["spec"]["type"] = "ClusterIP"
        if (
            d.get("kind") == "ConfigMap"
            and d["metadata"]["name"] == "inferenceservice-config"
        ):
            ingress = json.loads(d["data"]["ingress"])
            ingress["disableIstioVirtualHost"] = True
            d["data"]["ingress"] = json.dumps(ingress)
        if d.get("kind") == "ConfigMap" and d["metadata"]["name"] == "config-network":
            d.setdefault("data", {})["ingress-class"] = (
                "kourier.ingress.networking.knative.dev"
            )
        if d.get("kind") == "Deployment":
            d["spec"]["replicas"] = 1
            for c in d["spec"]["template"]["spec"]["containers"]:
                old = c["image"]
                matches = [
                    v
                    for v in refs.values()
                    if v.split("@")[0].removeprefix("docker.io/")
                    == old.split("@")[0].rsplit(":", 1)[0].removeprefix("docker.io/")
                ]
                if "kserve-controller:" in old:
                    matches = [
                        "docker.io/kserve/kserve-controller@sha256:74c5de4f166f04a12e5926af37751554e8f4be900bdf3368d0a348abf5f7b0a6"
                    ]
                assert len(matches) == 1, (old, matches)
                c["image"] = matches[0]
                c["resources"] = {
                    "requests": {"cpu": "10m", "memory": "64Mi"},
                    "limits": {"cpu": "25m", "memory": "512Mi"},
                }
        out.append(d)
    (root / target).write_text(yaml.safe_dump_all(out, sort_keys=False))
print("Pinned manifests generated; 275m controller CPU, 175m predictor/queue maximum.")
