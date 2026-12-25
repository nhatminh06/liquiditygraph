"""Offline safeguards for the explicitly enabled recovery harness."""

from copy import deepcopy

import pytest

from scripts.m46_acceptance import compare_data, resource_ids
from scripts.m46_probe import record_digest


def test_kafka_digest_binds_offsets_keys_and_bytes():
    records = [(0, b"key", b"one"), (1, b"key", b"two")]
    assert record_digest(records) == record_digest(records)
    assert record_digest(records) != record_digest([(0, b"other", b"one"), records[1]])
    with pytest.raises(ValueError, match="noncontiguous"):
        record_digest([records[0], (2, b"key", b"two")])


def test_recovery_comparison_rejects_loss_reseeding_and_changed_vectors():
    before = {
        "topics": {"input": {"sha256": "a", "count": 2002}},
        "consumer_offset": 37,
        "processor_offsets": {"flink": 2002, "materializer": 5},
        "raw_snapshot_sha256": "b",
        "feature_id": "fixture",
        "vector": {"liquidity": 1000},
        "prediction": 0.2,
        "ttl_ms": 900000,
    }
    after = deepcopy(before)
    after["ttl_ms"] = 850000
    compare_data(before, after)
    for key, value in (("topics", {}), ("vector", {}), ("ttl_ms", 900001)):
        changed = deepcopy(after)
        changed[key] = value
        with pytest.raises(ValueError):
            compare_data(before, changed)


def test_persistent_resource_identity_is_distinct_from_expected_pod_restarts():
    doc = {
        "items": [
            {
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": "data", "uid": "pvc-original"},
            },
            {"kind": "Pod", "metadata": {"name": "redis-0", "uid": "pod-new"}},
        ]
    }
    assert resource_ids(doc, "PersistentVolumeClaim") == {"data": "pvc-original"}


def test_replay_acl_keeps_default_user_disabled_and_preserves_named_users():
    from scripts.m46_acceptance import REPLAY_RULE, replay_safe_config

    config = "protected-mode yes\nuser default off\nuser materializer on >test-only ~lg:* +@all\n"
    expected = config.replace("user default off", REPLAY_RULE)
    assert replay_safe_config(config) == expected
    assert replay_safe_config(expected) == expected
    assert "user default off" in expected and "nopass" not in expected
    with pytest.raises(ValueError, match="unreviewed"):
        replay_safe_config("user default on nopass +@all\n")


def test_revision_pair_allows_only_the_intended_functional_change():
    from scripts.m46_acceptance import validate_revision_values

    a = {"app": {"onlineInference": True}, "images": {"application": "approved"}}
    b = deepcopy(a)
    b["app"]["onlineInference"] = False
    validate_revision_values(a, b)
    with pytest.raises(ValueError):
        validate_revision_values(a, a)
    b["images"]["application"] = "unapproved"
    with pytest.raises(ValueError, match="unexpected configuration"):
        validate_revision_values(a, b)


def test_unpublished_revision_stops_before_cluster_mutation(monkeypatch):
    from types import SimpleNamespace

    from scripts import m46_acceptance as acceptance

    monkeypatch.setattr(
        acceptance.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=1)
    )

    def forbidden(*args, **kwargs):
        raise AssertionError("unpublished revisions must not touch Kubernetes")

    monkeypatch.setattr(acceptance, "kubectl", forbidden)
    result = acceptance.git_cycle("a" * 40, "b" * 40, "fixture")
    assert result["status"] == "BLOCKED"


def test_missing_revision_pair_requires_no_network_or_cluster_access(monkeypatch):
    from scripts import m46_acceptance as acceptance

    def forbidden(*args, **kwargs):
        raise AssertionError("missing revision pair must stop before external actions")

    monkeypatch.setattr(acceptance.subprocess, "run", forbidden)
    monkeypatch.setattr(acceptance, "kubectl", forbidden)
    assert acceptance.git_cycle(None, None, "fixture")["status"] == "BLOCKED"
