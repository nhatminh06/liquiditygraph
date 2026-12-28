"""Offline process and topic contracts; broker and HTTP runtime require opt-in tests."""

import json
import os
from types import SimpleNamespace

import pytest

from liquiditygraph import deploy


def test_topic_setup_accepts_exact_single_partition_replay():
    class Admin:
        def __init__(self):
            self.topics = {}

        def list_topics(self, timeout):
            return SimpleNamespace(topics=self.topics)

        def create_topics(self, topics):
            for topic in topics:
                self.topics[topic.topic] = SimpleNamespace(partitions={0: object()})
            return {
                topic.topic: SimpleNamespace(result=lambda timeout: None)
                for topic in topics
            }

    admin = Admin()
    deploy.prepare_topics(admin, "transactions", "features")
    deploy.prepare_topics(admin, "transactions", "features")
    admin.topics["features"].partitions[1] = object()
    with pytest.raises(ValueError, match="partition"):
        deploy.prepare_topics(admin, "transactions", "features")


def test_materializer_status_is_bounded_and_has_readiness_gate():
    state = deploy.MaterializerStatus()
    assert state.response("/healthz")[0] == 200
    assert state.response("/readyz")[0] == 503
    state.observe({"received": 2, "applied": 1, "duplicate": 1}, 0)
    assert state.response("/readyz")[0] == 200
    assert b"lg_materializer_applied_total" in state.response("/metrics")[1]
    state.observe(None, 1)
    assert state.response("/readyz")[0] == 503
    assert state.response("/unknown")[0] == 404


def test_materializer_readiness_fails_when_redis_is_unavailable():
    state = deploy.MaterializerStatus(SimpleNamespace(ping=lambda: False))
    state.observe({"received": 1}, 0)
    assert state.response("/readyz")[0] == 503
    metrics = state.response("/metrics")[1].decode()
    assert "lg_materializer_redis_available 0.0" in metrics


def test_materializer_exports_redis_health_without_connection_details():
    state = deploy.MaterializerStatus(SimpleNamespace(ping=lambda: True))
    state.observe({"received": 1}, 0)
    assert state.response("/readyz")[0] == 200
    metrics = state.response("/metrics")[1].decode()
    assert "lg_materializer_redis_available 1.0" in metrics
    assert "password" not in metrics.lower()


def test_secret_is_staged_as_private_file(tmp_path):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_text('{"simulation_id":"r4trial","connection":{}}')
    source.chmod(0o440)
    deploy.stage_config(source, target, expected_simulation="r4trial")
    assert target.read_bytes() == source.read_bytes()
    assert os.stat(target).st_mode & 0o777 == 0o600
    with pytest.raises(FileExistsError):
        deploy.stage_config(source, target, expected_simulation="r4trial")


@pytest.mark.parametrize("simulation", ["", "*", "a/b", "a,b", "x" * 129])
def test_secret_staging_rejects_malformed_simulation(tmp_path, simulation):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_text(json.dumps({"simulation_id": simulation, "connection": {}}))
    source.chmod(0o440)
    with pytest.raises(ValueError, match="simulation"):
        deploy.stage_config(source, target, expected_simulation="r4trial")
    assert not target.exists()


def test_secret_staging_rejects_cross_simulation_config(tmp_path):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_text('{"simulation_id":"other-sim","connection":{}}')
    source.chmod(0o440)
    with pytest.raises(ValueError, match="simulation"):
        deploy.stage_config(source, target, expected_simulation="r4trial")
    assert not target.exists()


def test_release_build_uses_hosted_runner_and_main_only_exact_approval():
    from pathlib import Path

    import yaml

    workflow = yaml.safe_load(Path(".github/workflows/ci.yml").read_text())
    events = workflow.get("on", workflow.get(True))
    publish_input = events["workflow_dispatch"]["inputs"]["publish_image"]
    assert publish_input["type"] == "boolean" and publish_input["default"] is False
    qualification_build = next(
        x
        for x in workflow["jobs"]["qualify"]["steps"]
        if x.get("name") == "Build isolated qualification image (never published)"
    )
    assert qualification_build["if"] == (
        "steps.scope.outputs.docs_only != 'true' && github.event_name != 'workflow_dispatch'"
    )
    for job_name in ("authorize-release", "approved-release-image"):
        job = workflow["jobs"][job_name]
        assert "github.actor == 'nhatminh06'" in job["if"]
        assert "github.triggering_actor == 'nhatminh06'" in job["if"]
        assert "github.run_attempt == 1" in job["if"]
        assert "refs/heads/main" in job["if"]
        assert "github.sha == inputs.approved_commit" in job["if"]
        assert "github.workflow_sha == inputs.approved_commit" in job["if"]

    job = workflow["jobs"]["approved-release-image"]
    assert job["runs-on"] == "ubuntu-latest"
    assert job["environment"] == "approved-release"
    assert job["needs"] == ["qualify", "authorize-release"]
    authorize = workflow["jobs"]["authorize-release"]["steps"][0]["run"]
    assert 'test "$GITHUB_REF" = refs/heads/main' in authorize
    assert "@refs/heads/main" in authorize
    assert 'test "$APPROVED_COMMIT" = "$TRUSTED_COMMIT"' in authorize
    steps = job["steps"]
    retrieve = next(
        x
        for x in steps
        if x.get("name") == "Verify and stage the owner-prepared MLflow release bundle"
    )
    assert (
        "--bundle artifacts/release/liquiditygraph-logistic-v1.0.1" in retrieve["run"]
    )
    assert "--approval .github/release-model-v1.0.1.json" in retrieve["run"]
    assert "MLFLOW_RELEASE_TRACKING_URI" not in job["env"]
    publish = next(
        x
        for x in steps
        if x.get("name") == "Publish immutable commit-tagged image to private OCIR"
    )
    assert "inputs.publish_image" in publish["if"]
    check = next(x for x in steps if x.get("name") == "Check release inputs")
    assert "APPROVED_PUBLICATION_COMMIT" in check["env"]["TRUSTED_PUBLICATION_COMMIT"]
    assert 'test "$TRUSTED_PUBLICATION_COMMIT" = "$GITHUB_SHA"' in check["run"]
    assert '== "release"' in check["run"]
    smoke = next(
        x
        for x in steps
        if x.get("name") == "Verify release container prediction parity"
    )
    assert steps.index(smoke) < steps.index(publish)
    assert "scripts.container_smoke" in smoke["run"]
    assert (
        "--resource memory=2g"
        in next(x for x in steps if x.get("id") == "security-scan")["run"]
    )


def test_docs_only_ci_keeps_required_check_and_uses_exact_allowlist():
    from pathlib import Path

    import yaml

    workflow = yaml.safe_load(Path(".github/workflows/ci.yml").read_text())
    qualify = workflow["jobs"]["qualify"]
    assert "if" not in qualify and "needs" not in qualify
    steps = qualify["steps"]
    scope = next(step for step in steps if step.get("id") == "scope")
    allowed = (
        "README.md|docs/ARCHITECTURE.md|docs/ROADMAP.md|"
        "docs/architecture/liquiditygraph.svg|docs/architecture/liquiditygraph.drawio"
    )
    assert allowed in scope["run"]
    assert (
        '[[ "$EVENT_NAME" == pull_request || "$EVENT_NAME" == push ]]' in scope["run"]
    )
    docs = next(
        step
        for step in steps
        if step.get("name") == "Validate documentation links and architecture assets"
    )
    assert docs["if"] == "steps.scope.outputs.docs_only == 'true'"
    assert "workflow_dispatch" not in docs["if"]
    for job_name in ("authorize-release", "approved-release-image"):
        job = workflow["jobs"][job_name]
        assert "docs_only" not in job["if"]
        assert all(
            "steps.scope.outputs.docs_only" not in step.get("if", "")
            for step in job.get("steps", [])
        )


def test_release_manifest_is_explicitly_authorized_and_keeps_qualified_model():
    import json
    from pathlib import Path

    approval = json.loads(Path(".github/release-model-v1.0.1.json").read_text())
    assert approval["authorization"] == "release"
    assert approval["registry"] == {
        "name": "liquiditygraph-hera-lg-hera-oke-m5",
        "version": "1",
        "run_id": "d5f765b8c72e4ceea4b89976c41513de",
        "artifact_uri": "mlflow-artifacts:/1/d5f765b8c72e4ceea4b89976c41513de/artifacts",
    }
    assert approval["serving"] == {
        "name": "liquiditygraph-logistic",
        "version": "1",
    }
    assert approval["model_sha256"] == (
        "6645ded27616f1c71916c4ffb51a2f36def1b0e693c7b68f7947f99dba01f949"
    )
    assert approval["metadata_sha256"] == (
        "2f2e8eb32e26e5782fc287ba8195279483114aaf7144cd320baf229a1f15b7a1"
    )
    assert approval["schema_sha256"] == (
        "1e3024ededc07f8615c5b177df610722158f16c7c1ed7d12c028a0765f63906f"
    )
    assert approval["dataset"]["sha256"] == (
        "2d1c0cdd47206a35cdddd19ddcc7412cae55e92f8e63410e081b17525b2f3b88"
    )
    assert approval["logical_dataset_sha256"] == (
        "ed2d2769659936fbaa118db52193b834ae93e491511bbb699caf197e9b4d3981"
    )
    assert approval["threshold"] == 0.2
