"""Bounded immutable Bronze storage over authenticated S3; runtime unqualified."""

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from .generator import validate_dataset


def storage_client(endpoint):
    url = urlparse(endpoint)
    access = os.environ.get("LG_S3_ACCESS_KEY")
    secret = os.environ.get("LG_S3_SECRET_KEY")
    if (
        not access
        or not secret
        or url.username
        or url.password
        or url.query
        or url.fragment
        or url.path not in ("", "/")
        or url.scheme not in ("http", "https")
        or not url.hostname
    ):
        raise ValueError("explicit credentials and valid storage endpoint required")
    if url.scheme == "http" and url.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("unencrypted storage must be localhost-only")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name="us-east-1",
        config=Config(
            connect_timeout=3,
            read_timeout=10,
            retries={"total_max_attempts": 3, "mode": "standard"},
            s3={"addressing_style": "path"},
        ),
    )


def checksum(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class BronzeStore:
    def __init__(self, client, bucket):
        if not re.fullmatch(r"liquiditygraph-[a-z0-9-]{3,48}", bucket):
            raise ValueError("project-specific bucket required")
        self.client = client
        self.bucket = bucket

    def initialize(self):
        try:
            try:
                self.client.head_bucket(Bucket=self.bucket)
            except ClientError as exc:
                if exc.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
                    raise
                self.client.create_bucket(Bucket=self.bucket)
        except (ClientError, BotoCoreError) as exc:
            raise RuntimeError("bucket initialization failed") from exc

    def upload(self, path):
        path = Path(path)
        if path.stat().st_size >= 100_000_000:
            raise ValueError("dataset exceeds bounded transfer limit")
        validate_dataset(path)
        manifest = json.loads(Path(str(path) + ".manifest.json").read_text())
        if (
            manifest.get("provenance") != "synthetic"
            or manifest.get("schema_version") != 1
        ):
            raise ValueError("unsupported Bronze provenance/schema")
        digest = checksum(path)
        if digest != manifest["sha256"]:
            raise ValueError("dataset identity mismatch")
        date = manifest["config"]["start"][:10]
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            raise ValueError("invalid dataset partition")
        key = (
            f"bronze/synthetic/schema=1/date={date}/sha256={digest}/transactions.jsonl"
        )
        try:
            with path.open("rb") as stream:
                self.client.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=stream,
                    Metadata={
                        "sha256": digest,
                        "schema-version": "1",
                        "provenance": "synthetic",
                    },
                    IfNoneMatch="*",
                )
            blob = json.dumps(manifest, sort_keys=True).encode()
            self.client.put_object(
                Bucket=self.bucket,
                Key=key + ".manifest.json",
                Body=blob,
                Metadata={"sha256": hashlib.sha256(blob).hexdigest()},
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] in (
                "PreconditionFailed",
                "412",
                "ConditionalRequestConflict",
            ):
                raise FileExistsError(
                    "immutable dataset already exists or conflicts"
                ) from exc
            raise RuntimeError("Bronze upload failed") from exc
        except BotoCoreError as exc:
            raise RuntimeError("Bronze connection failed") from exc
        return key

    def metadata(self, key):
        return self.client.head_object(Bucket=self.bucket, Key=key)

    def list_objects(self):
        for page in self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix="bronze/"
        ):
            for item in page.get("Contents", []):
                yield item["Key"]

    def download(self, key, target):
        if not re.fullmatch(
            r"bronze/synthetic/schema=1/date=\d{4}-\d{2}-\d{2}/sha256=[0-9a-f]{64}/transactions.jsonl",
            key,
        ):
            raise ValueError("invalid Bronze key")
        target = Path(target)
        if target.exists():
            raise FileExistsError("download target exists")
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
            expected = key.split("sha256=")[1].split("/")[0]
            if response["Metadata"].get("sha256") != expected:
                raise ValueError("object metadata mismatch")
            digest = hashlib.sha256()
            size = 0
            with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output:
                temporary = Path(output.name)
                with response["Body"] as body:
                    while chunk := body.read(1024 * 1024):
                        size += len(chunk)
                        if size >= 100_000_000:
                            raise ValueError("download exceeds limit")
                        digest.update(chunk)
                        output.write(chunk)
            if digest.hexdigest() != expected:
                raise ValueError("object checksum mismatch")
            manifest_response = self.client.get_object(
                Bucket=self.bucket, Key=key + ".manifest.json"
            )
            with manifest_response["Body"] as body:
                blob = body.read(1_000_001)
            if len(blob) > 1_000_000 or hashlib.sha256(
                blob
            ).hexdigest() != manifest_response["Metadata"].get("sha256"):
                raise ValueError("manifest integrity mismatch")
            manifest = json.loads(blob)
            if manifest.get("sha256") != expected:
                raise ValueError("manifest dataset mismatch")
            os.link(temporary, target)
            Path(str(target) + ".manifest.json").write_bytes(blob)
        except (ClientError, BotoCoreError) as exc:
            raise RuntimeError("Bronze download failed") from exc
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
