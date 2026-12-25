import io
from datetime import UTC, datetime

import pytest
from botocore.exceptions import ClientError

from liquiditygraph.generator import Config, export
from liquiditygraph.storage import BronzeStore, storage_client


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.buckets = set()

    def head_bucket(self, Bucket):
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "404"}}, "HeadBucket")

    def create_bucket(self, Bucket):
        self.buckets.add(Bucket)

    def put_object(self, Bucket, Key, Body, Metadata, IfNoneMatch):
        assert IfNoneMatch == "*"
        if Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = (Body.read() if hasattr(Body, "read") else Body, Metadata)

    def get_object(self, Bucket, Key):
        data, metadata = self.objects[Key]
        return {"Body": io.BytesIO(data), "Metadata": metadata}

    def head_object(self, Bucket, Key):
        data, metadata = self.objects[Key]
        return {"ContentLength": len(data), "Metadata": metadata}

    def get_paginator(self, name):
        return self

    def paginate(self, **kwargs):
        return [{"Contents": [{"Key": k} for k in self.objects]}]


def test_bronze_roundtrip(tmp_path):
    source = tmp_path / "events.jsonl"
    manifest = export(
        Config(3, 20, 42, "normal", datetime(2026, 1, 1, tzinfo=UTC), 10, 1000, 100),
        source,
    )
    s3 = MemoryS3()
    store = BronzeStore(s3, "liquiditygraph-bronze")
    store.initialize()
    key = store.upload(source)
    assert manifest["sha256"] in key
    target = tmp_path / "restored.jsonl"
    store.download(key, target)
    assert target.read_bytes() == source.read_bytes()
    assert store.metadata(key)["Metadata"]["sha256"] == manifest["sha256"]
    assert key in list(store.list_objects())
    with pytest.raises(FileExistsError):
        store.upload(source)
    _data, meta = s3.objects[key]
    s3.objects[key] = (b"corrupt", meta)
    with pytest.raises(ValueError):
        store.download(key, tmp_path / "bad.jsonl")
    assert not (tmp_path / "bad.jsonl").exists()


def test_invalid_configuration(monkeypatch):
    monkeypatch.delenv("LG_S3_ACCESS_KEY", raising=False)
    monkeypatch.delenv("LG_S3_SECRET_KEY", raising=False)
    with pytest.raises(ValueError):
        storage_client("http://127.0.0.1:9000")
    monkeypatch.setenv("LG_S3_ACCESS_KEY", "test-only")
    monkeypatch.setenv("LG_S3_SECRET_KEY", "test-only-secret")
    with pytest.raises(ValueError):
        storage_client("http://public.example")
    client = storage_client("http://127.0.0.1:9000")
    assert client.meta.config.connect_timeout == 3
    assert client.meta.config.retries["total_max_attempts"] == 3


def test_unauthorized_initialize():
    class Denied(MemoryS3):
        def head_bucket(self, **kwargs):
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "HeadBucket")

    with pytest.raises(RuntimeError):
        BronzeStore(Denied(), "liquiditygraph-bronze").initialize()


def test_transfer_failures(tmp_path):
    from botocore.exceptions import EndpointConnectionError

    class Disconnected(MemoryS3):
        def get_object(self, **kwargs):
            raise EndpointConnectionError(endpoint_url="http://127.0.0.1:9000")

    store = BronzeStore(Disconnected(), "liquiditygraph-bronze")
    key = (
        "bronze/synthetic/schema=1/date=2026-01-01/sha256="
        + "a" * 64
        + "/transactions.jsonl"
    )
    with pytest.raises(RuntimeError, match="download"):
        store.download(key, tmp_path / "missing")
    with pytest.raises(ValueError):
        store.download("other", tmp_path / "missing")
    with pytest.raises(ValueError):
        BronzeStore(MemoryS3(), "unrelated")


def test_manifest_corruption(tmp_path):
    source = tmp_path / "events.jsonl"
    export(
        Config(3, 20, 42, "normal", datetime(2026, 1, 1, tzinfo=UTC), 10, 1000, 100),
        source,
    )
    s3 = MemoryS3()
    store = BronzeStore(s3, "liquiditygraph-bronze")
    store.initialize()
    key = store.upload(source)
    s3.objects[key + ".manifest.json"] = (b"bad", {"sha256": "bad"})
    with pytest.raises(ValueError, match="manifest"):
        store.download(key, tmp_path / "restored")
    assert not (tmp_path / "restored").exists()
