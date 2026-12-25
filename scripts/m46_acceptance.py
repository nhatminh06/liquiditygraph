"""Bounded development recovery acceptance; --execute explicitly permits restarts."""

import argparse
import base64
import hashlib
import json
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import yaml

CONTEXT = "kind-liquiditygraph"


def kubectl(namespace, *args, data=None, timeout=100):
    result = subprocess.run(
        ["kubectl", "--context", CONTEXT, "-n", namespace, *args],
        input=data,
        text=True,
        capture_output=True,
        timeout=timeout,
        check=True,
    )
    return result.stdout


REPLAY_RULE = (
    "user default off resetkeys ~lg:online:v1:* -@all +hset +pexpireat +set +select"
)


def replay_safe_config(config):
    lines = config.splitlines()
    defaults = [line for line in lines if line.startswith("user default ")]
    if defaults not in (
        ["user default off"],
        [REPLAY_RULE.removesuffix(" +select")],
        [REPLAY_RULE],
    ):
        raise ValueError("unreviewed default-user configuration; stop")
    return (
        "\n".join(
            REPLAY_RULE if line.startswith("user default ") else line for line in lines
        )
        + "\n"
    )


def configure_replay():
    workload = json.loads(
        kubectl(
            "liquiditygraph", "get", "statefulset", "liquiditygraph-redis", "-o", "json"
        )
    )
    name = next(
        v["secret"]["secretName"]
        for v in workload["spec"]["template"]["spec"]["volumes"]
        if v["name"] == "config"
    )
    secret = json.loads(kubectl("liquiditygraph", "get", "secret", name, "-o", "json"))
    original = base64.b64decode(secret["data"]["redis.conf"]).decode()
    corrected = replay_safe_config(original)
    patch = {"data": {"redis.conf": base64.b64encode(corrected.encode()).decode()}}
    kubectl(
        "liquiditygraph",
        "patch",
        "secret",
        name,
        "--type=merge",
        "--patch-file",
        "/dev/stdin",
        data=json.dumps(patch),
    )
    return {
        "before_sha256": hashlib.sha256(original.encode()).hexdigest(),
        "after_sha256": hashlib.sha256(corrected.encode()).hexdigest(),
        "default_user": "off",
        "internal_replay_commands": ["hset", "pexpireat", "set", "select"],
    }


def resource_ids(document, kind):
    return {
        x["metadata"]["name"]: x["metadata"]["uid"]
        for x in document["items"]
        if x["kind"] == kind
    }


def compare_data(before, after):
    for key in (
        "topics",
        "consumer_offset",
        "processor_offsets",
        "raw_snapshot_sha256",
        "feature_id",
        "vector",
        "prediction",
    ):
        if before[key] != after[key]:
            raise ValueError(f"recovery changed {key}")
    if not 0 < after["ttl_ms"] < before["ttl_ms"]:
        raise ValueError("fixture TTL was reset or expired")


def application():
    return json.loads(
        kubectl("argocd", "get", "application", "liquiditygraph", "-o", "json")
    )


def manual_sync(revision, resource=None):
    app = application()
    if app.get("operation"):
        raise RuntimeError("another application operation is active")
    sync = {
        "revision": revision,
        "prune": False,
        "strategy": {"apply": {"force": False}},
    }
    if resource:
        sync["resources"] = [resource]
    patch = {"operation": {"initiatedBy": {"username": "m46-acceptance"}, "sync": sync}}
    kubectl(
        "argocd",
        "patch",
        "application",
        "liquiditygraph",
        "--type=merge",
        "--patch-file",
        "/dev/stdin",
        data=json.dumps(patch),
    )
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        app = application()
        state = app.get("status", {}).get("operationState", {})
        if not app.get("operation") and state.get("phase") in (
            "Succeeded",
            "Failed",
            "Error",
        ):
            if state["phase"] != "Succeeded":
                raise RuntimeError(
                    "controlled sync failed: " + state.get("message", "")
                )
            return app
        time.sleep(1)
    raise TimeoutError("controlled synchronization deadline")


def drift_check(revision):
    before = json.loads(
        kubectl(
            "liquiditygraph", "get", "service", "liquiditygraph-inference", "-o", "json"
        )
    )
    label = before["metadata"]["labels"]["app.kubernetes.io/name"]
    kubectl(
        "liquiditygraph",
        "label",
        "service",
        "liquiditygraph-inference",
        "app.kubernetes.io/name=m46-drift",
        "--overwrite",
    )
    try:
        kubectl(
            "argocd",
            "annotate",
            "application",
            "liquiditygraph",
            "argocd.argoproj.io/refresh=normal",
            "--overwrite",
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if (
                application().get("status", {}).get("sync", {}).get("status")
                == "OutOfSync"
            ):
                break
            time.sleep(1)
        else:
            raise TimeoutError("drift was not detected")
        manual_sync(
            revision,
            {"group": "", "kind": "Service", "name": "liquiditygraph-inference"},
        )
        after = json.loads(
            kubectl(
                "liquiditygraph",
                "get",
                "service",
                "liquiditygraph-inference",
                "-o",
                "json",
            )
        )
        assert after["metadata"]["labels"]["app.kubernetes.io/name"] == label
        assert after["metadata"]["uid"] == before["metadata"]["uid"]
        return {
            "detected": "OutOfSync",
            "restored": True,
            "service_uid": after["metadata"]["uid"],
        }
    finally:
        live = json.loads(
            kubectl(
                "liquiditygraph",
                "get",
                "service",
                "liquiditygraph-inference",
                "-o",
                "json",
            )
        )
        if live["metadata"]["labels"].get("app.kubernetes.io/name") != label:
            kubectl(
                "liquiditygraph",
                "label",
                "service",
                "liquiditygraph-inference",
                "app.kubernetes.io/name=" + label,
                "--overwrite",
            )


def api_behavior(identity):
    code = (
        "import json,urllib.request,urllib.error; q=urllib.request.Request('http://127.0.0.1:8000/v1/predict/institution',data=json.dumps({'schema_version':1,'institution_id':"
        + repr(identity + "-good")
        + "}).encode(),headers={'Content-Type':'application/json'});\ntry:\n r=urllib.request.urlopen(q,timeout=5);print(json.dumps({'status':r.status,'body':json.load(r)}))\nexcept urllib.error.HTTPError as e:print(json.dumps({'status':e.code,'body':json.load(e)}))"
    )
    return json.loads(
        kubectl(
            "liquiditygraph",
            "exec",
            "deployment/liquiditygraph-inference",
            "--",
            "python",
            "-c",
            code,
        )
    )


def validate_revision_values(a, b):
    expected = json.loads(json.dumps(a))
    if (
        a.get("app", {}).get("onlineInference") is not True
        or b.get("app", {}).get("onlineInference") is not False
    ):
        raise ValueError("revision A must enable and B must disable online inference")
    expected["app"]["onlineInference"] = False
    if expected != b:
        raise ValueError("unexpected configuration change beyond online inference")


def git_cycle(revision_a, revision_b, identity):
    if not revision_a or not revision_b:
        return {
            "status": "BLOCKED",
            "reason": "two distinguishable revisions require authorized publication",
        }
    for revision in (revision_a, revision_b):
        if len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision):
            raise ValueError("immutable Git SHA required")
        probe = subprocess.run(
            ["git", "fetch", "--dry-run", "origin", revision],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            check=False,
            timeout=45,
        )
        if probe.returncode:
            return {
                "status": "BLOCKED",
                "reason": "required immutable revision unavailable remotely",
                "revision": revision,
            }
    difference = subprocess.check_output(
        ["git", "diff", revision_a, revision_b, "--", "charts/liquiditygraph"],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
    )
    if not difference:
        raise ValueError("identical chart revisions cannot qualify functional rollback")
    values = []
    for revision in (revision_a, revision_b):
        raw = subprocess.check_output(
            ["git", "show", revision + ":charts/liquiditygraph/values.yaml"],
            cwd=Path(__file__).resolve().parents[1],
            text=True,
        )
        values.append(yaml.safe_load(raw))
    validate_revision_values(*values)
    inline = (
        yaml.safe_load(application()["spec"]["source"]["helm"].get("values", "")) or {}
    )
    if "onlineInference" in inline.get("app", {}):
        raise ValueError("inline values override the revision behavior")
    original = application()
    observations = []
    try:
        for revision, expected in (
            (revision_a, 200),
            (revision_b, 503),
            (revision_a, 200),
        ):
            patch = {
                "metadata": {
                    "annotations": {"liquiditygraph.io/approved-revision": revision}
                },
                "spec": {"source": {"targetRevision": revision}},
            }
            kubectl(
                "argocd",
                "patch",
                "application",
                "liquiditygraph",
                "--type=merge",
                "--patch-file",
                "/dev/stdin",
                data=json.dumps(patch),
            )
            manual_sync(revision)
            kubectl(
                "liquiditygraph",
                "rollout",
                "status",
                "deployment/liquiditygraph-inference",
                "--timeout=90s",
            )
            response = api_behavior(identity)
            assert response["status"] == expected, response["status"]
            observations.append({"revision": revision, **response})
    except Exception:
        original_revision = original["spec"]["source"]["targetRevision"]
        restore = {
            "metadata": {
                "annotations": {
                    "liquiditygraph.io/approved-revision": original_revision
                }
            },
            "spec": {"source": {"targetRevision": original_revision}},
        }
        kubectl(
            "argocd",
            "patch",
            "application",
            "liquiditygraph",
            "--type=merge",
            "--patch-file",
            "/dev/stdin",
            data=json.dumps(restore),
        )
        manual_sync(original_revision)
        raise
    assert (
        observations[0]["body"]["feature_id"] == observations[2]["body"]["feature_id"]
    )
    assert (
        observations[0]["body"]["probability"] == observations[2]["body"]["probability"]
    )
    return {"status": "PASS", "observations": observations}


def run(output, revision_a=None, revision_b=None):
    assert (
        shutil.disk_usage(Path(__file__).resolve().parents[1]).free >= 30 * 1024**3
    ), "disk reserve below 30 GiB"
    identity = "m46-" + uuid.uuid4().hex[:12]
    output.mkdir(parents=True, exist_ok=False)
    report = {
        "identity": identity,
        "status": "PARTIAL",
        "functional_git_rollback": "BLOCKED: new distinguishable source revisions require publication; no push authorized",
    }
    started = time.monotonic()
    try:
        before = json.loads(kubectl("liquiditygraph", "get", "pods,pvc", "-o", "json"))
        app = json.loads(
            kubectl("argocd", "get", "application", "liquiditygraph", "-o", "json")
        )
        assert "automated" not in app["spec"]["syncPolicy"]
        assert (
            app["status"]["sync"]["status"] == "Synced"
            and app["status"]["health"]["status"] == "Healthy"
        )
        report["git_revision"] = app["spec"]["source"]["targetRevision"]
        probe = Path(__file__).with_name("m46_probe.py").read_text()

        def invoke(mode):
            return json.loads(
                kubectl(
                    "liquiditygraph",
                    "exec",
                    "-i",
                    "deployment/liquiditygraph-materializer",
                    "--",
                    "python",
                    "-",
                    mode,
                    identity,
                    data=probe,
                    timeout=90,
                )
            )

        backup = output / "redis-aof-before.tar"
        with backup.open("wb") as destination:
            subprocess.run(
                [
                    "kubectl",
                    "--context",
                    CONTEXT,
                    "-n",
                    "liquiditygraph",
                    "exec",
                    "liquiditygraph-redis-0",
                    "--",
                    "tar",
                    "-C",
                    "/data",
                    "-cf",
                    "-",
                    "appendonlydir",
                ],
                stdout=destination,
                stderr=subprocess.PIPE,
                check=True,
                timeout=30,
            )
        report["aof_backup_sha256"] = hashlib.sha256(backup.read_bytes()).hexdigest()
        report["replay_acl"] = configure_replay()
        report["before"] = invoke("seed")
        (output / "before-resources.json").write_text(json.dumps(before, indent=2))
        for component in ("redis", "kafka"):
            began = time.monotonic()
            kubectl(
                "liquiditygraph",
                "delete",
                "pod",
                f"liquiditygraph-{component}-0",
                timeout=90,
            )
            kubectl(
                "liquiditygraph",
                "rollout",
                "status",
                f"statefulset/liquiditygraph-{component}",
                "--timeout=90s",
            )
            report[component + "_restart_seconds"] = time.monotonic() - began
            if component == "redis":
                logs = kubectl("liquiditygraph", "logs", "liquiditygraph-redis-0")
                (output / "redis-recovery.log").write_text(logs)
                assert "append only file" in logs, "AOF recovery not evidenced"
                assert "AOF-loading-client" not in logs, "AOF replay ACL failure"
        report["after"] = invoke("recover")
        compare_data(report["before"], report["after"])
        report["functional_git_rollback"] = git_cycle(revision_a, revision_b, identity)
        if report["functional_git_rollback"]["status"] == "PASS":
            report["git_revision"] = revision_a
        report["drift"] = drift_check(report["git_revision"])
        kubectl(
            "argocd", "rollout", "restart", "statefulset/argocd-application-controller"
        )
        kubectl(
            "argocd",
            "rollout",
            "status",
            "statefulset/argocd-application-controller",
            "--timeout=90s",
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            final_app = json.loads(
                kubectl("argocd", "get", "application", "liquiditygraph", "-o", "json")
            )
            if (
                final_app["status"]["sync"]["status"] == "Synced"
                and final_app["status"]["health"]["status"] == "Healthy"
            ):
                break
            time.sleep(1)
        assert final_app["spec"]["source"]["targetRevision"] == report["git_revision"]
        assert (
            final_app["status"]["sync"]["status"] == "Synced"
            and final_app["status"]["health"]["status"] == "Healthy"
        )
        after = json.loads(kubectl("liquiditygraph", "get", "pods,pvc", "-o", "json"))
        assert resource_ids(before, "PersistentVolumeClaim") == resource_ids(
            after, "PersistentVolumeClaim"
        )
        old, new = resource_ids(before, "Pod"), resource_ids(after, "Pod")
        for name, uid in old.items():
            if report["functional_git_rollback"][
                "status"
            ] == "PASS" and name.startswith("liquiditygraph-inference-"):
                continue
            if name not in ("liquiditygraph-redis-0", "liquiditygraph-kafka-0"):
                assert new.get(name) == uid, (name, "unexpected Pod replacement")
        assert all(
            old[name] != new[name]
            for name in ("liquiditygraph-redis-0", "liquiditygraph-kafka-0")
        )
        assert all(
            c.get("lastState", {}).get("terminated", {}).get("reason") != "OOMKilled"
            for pod in after["items"]
            for c in pod.get("status", {}).get("containerStatuses", [])
        )
        report["pvc_ids"] = resource_ids(after, "PersistentVolumeClaim")
        report["pod_ids_before"] = old
        report["pod_ids_after"] = new
        report["recovery_status"] = "PASS"
        report["controller_recovery"] = "PASS"
        report["final_api"] = api_behavior(identity)
        assert report["final_api"]["status"] == 200
        if report["functional_git_rollback"]["status"] == "PASS":
            report["status"] = "PASS"
    except Exception as exc:
        report["recovery_status"] = "FAILED"
        report["error"] = str(exc)
        raise
    finally:
        report["elapsed_seconds"] = time.monotonic() - started
        (output / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--revision-a")
    parser.add_argument("--revision-b")
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute is required for bounded Pod restarts")
    result = run(args.output, args.revision_a, args.revision_b)
    print(
        json.dumps(
            {
                key: result[key]
                for key in (
                    "status",
                    "recovery_status",
                    "elapsed_seconds",
                    "functional_git_rollback",
                )
            }
        )
    )

    raise SystemExit(0 if result["status"] == "PASS" else 2)
