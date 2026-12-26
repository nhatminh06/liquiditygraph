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
