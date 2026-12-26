"""Stream deterministic synthetic JSONL partitions into a private OCI bucket."""

import argparse
import base64
import hashlib
import json
import resource
import shutil
import subprocess
import time
import uuid
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from liquiditygraph.generator import Config, generate

GIB = 1024**3
PART_BYTES = 128 * 1024**2
MIN_FREE_BYTES = 30 * GIB
FIELDS = {
    "event_id",
    "schema_version",
    "timestamp",
    "sender",
    "receiver",
    "amount",
    "currency",
    "category",
    "outcome",
    "scenario",
}


def serialize(event):
    data = asdict(event)
    data["timestamp"] = event.timestamp.isoformat()
    return (json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode()


def write_partition(events, first_index, target_bytes, path):
    if min(first_index, target_bytes) < 0 or target_bytes == 0:
        raise ValueError("partition start and byte target must be valid")
    sha256, md5 = hashlib.sha256(), hashlib.md5()
    records = size = 0
    with path.open("wb") as stream:
        while size < target_bytes:
            event = next(events)
            expected_id = f"event-{first_index + records:012d}"
            if event.event_id != expected_id:
                raise ValueError("generator identity sequence changed")
            line = serialize(event)
            stream.write(line)
            sha256.update(line)
            md5.update(line)
            size += len(line)
            records += 1
    return {
        "first_index": first_index,
        "records": records,
        "bytes": size,
        "sha256": sha256.hexdigest(),
        "md5_base64": base64.b64encode(md5.digest()).decode(),
        "first_event_id": f"event-{first_index:012d}",
        "last_event_id": f"event-{first_index + records - 1:012d}",
    }


def _run_oci(args, *, output=True):
    result = subprocess.run(
        ["oci", *args, "--output", "json"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(f"OCI CLI operation failed: exit {result.returncode}")
    if not output or not result.stdout.strip():
        return {}
    return json.loads(result.stdout)


def _head(namespace, bucket, name):
    return _run_oci(
        [
            "os",
            "object",
            "head",
            "--namespace-name",
            namespace,
            "--bucket-name",
            bucket,
            "--name",
            name,
        ]
    )


def _upload(namespace, bucket, name, path, part):
    _run_oci(
        [
            "os",
            "object",
            "put",
            "--namespace-name",
            namespace,
            "--bucket-name",
            bucket,
            "--name",
            name,
            "--file",
            str(path),
            "--no-overwrite",
            "--no-multipart",
        ],
        output=False,
    )
    head = _head(namespace, bucket, name)
    if int(head["content-length"]) != part["bytes"]:
        raise ValueError("remote object length mismatch")
    if head.get("content-md5") != part["md5_base64"]:
        raise ValueError("remote object MD5 mismatch")
    part["etag"] = head.get("etag")


def _inventory(namespace, bucket, prefix):
    response = _run_oci(
        [
            "os",
            "object",
            "list",
            "--namespace-name",
            namespace,
            "--bucket-name",
            bucket,
            "--prefix",
            prefix,
            "--all",
        ]
    )
    data = response.get("objects", response.get("data", []))
    return {item["name"]: int(item["size"]) for item in data}


def _sample_readback(namespace, bucket, name, expected, path):
    _run_oci(
        [
            "os",
            "object",
            "get",
            "--namespace-name",
            namespace,
            "--bucket-name",
            bucket,
            "--name",
            name,
            "--file",
            str(path),
        ],
        output=False,
    )
    sha256, md5 = hashlib.sha256(), hashlib.md5()
    records = 0
    with path.open("rb") as stream:
        for line in stream:
            data = json.loads(line)
            if set(data) != FIELDS or data["event_id"] != (
                f"event-{expected['first_index'] + records:012d}"
            ):
                raise ValueError("remote sample schema or identity mismatch")
            if type(data["amount"]) is not int or data["schema_version"] != 1:
                raise ValueError("remote sample type or schema version mismatch")
            sha256.update(line)
            md5.update(line)
            records += 1
    assert path.stat().st_size == expected["bytes"]
    assert sha256.hexdigest() == expected["sha256"]
    assert base64.b64encode(md5.digest()).decode() == expected["md5_base64"]
    assert records == expected["records"]
    path.unlink()
    return {
        "bytes": expected["bytes"],
        "records": records,
        "sha256": sha256.hexdigest(),
    }


def _free_space(path):
    free = shutil.disk_usage(path).free
    if free < MIN_FREE_BYTES:
        raise RuntimeError("local free disk would cross the 30-GiB reserve")
    return free


def _config(target_bytes, seed):
    return Config(
        institutions=100,
        transactions=target_bytes // 64 + 1,
        seed=seed,
        scenario="normal",
        start=datetime(2026, 1, 1, tzinfo=UTC),
        frequency_seconds=1,
        initial_liquidity=10**15,
        max_amount=10**9,
    )


def pilot(namespace, bucket, work_dir, target_gib=100, pilot_gib=1, seed=20261225):
    work_dir.mkdir(parents=True, exist_ok=True)
    final_bytes, pilot_bytes = target_gib * GIB, pilot_gib * GIB
    if not 1 <= pilot_gib < target_gib:
        raise ValueError("pilot must be at least 1 GiB and smaller than final target")
    _free_space(work_dir)
    run_id = uuid.uuid4().hex[:12]
    prefix = f"datasets/synthetic-jsonl-v1-{run_id}"
    events = iter(generate(_config(final_bytes, seed)))
    objects, position, total_bytes = [], 0, 0
    started = time.monotonic()
    while total_bytes < pilot_bytes:
        _free_space(work_dir)
        path = work_dir / f"part-{len(objects):06d}.jsonl"
        part = write_partition(
            events, position, min(PART_BYTES, pilot_bytes - total_bytes), path
        )
        name = f"{prefix}/{path.name}"
        upload_started = time.monotonic()
        _upload(namespace, bucket, name, path, part)
        part["upload_seconds"] = time.monotonic() - upload_started
        path.unlink()
        part["name"] = name
        objects.append(part)
        position += part["records"]
        total_bytes += part["bytes"]
        print(
            json.dumps(
                {
                    "phase": "pilot",
                    "object": len(objects),
                    "records": position,
                    "physical_bytes": total_bytes,
                }
            ),
            flush=True,
        )
    inventory = _inventory(namespace, bucket, prefix)
    expected = {part["name"]: part["bytes"] for part in objects}
    if inventory != expected or sum(inventory.values()) < pilot_bytes:
        raise ValueError(
            "pilot remote inventory differs from uploaded partition manifest"
        )
    sample = work_dir / "remote-sample.jsonl"
    sample_result = _sample_readback(
        namespace, bucket, objects[0]["name"], objects[0], sample
    )
    elapsed = time.monotonic() - started
    manifest = {
        "status": "PILOT_PASS",
        "bucket": bucket,
        "prefix": prefix,
        "target_bytes": final_bytes,
        "pilot_target_bytes": pilot_bytes,
        "physical_bytes": sum(inventory.values()),
        "records": position,
        "seed": seed,
        "partition_target_bytes": PART_BYTES,
        "elapsed_seconds": elapsed,
        "throughput_bytes_per_second": sum(inventory.values()) / elapsed,
        "estimated_full_run_seconds_at_pilot_rate": final_bytes
        / (sum(inventory.values()) / elapsed),
        "sample_readback": sample_result,
        "objects": objects,
        "work_dir_free_bytes_after": _free_space(work_dir),
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
    }
    manifest_path = work_dir / f"pilot-{run_id}.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest_path


def continue_to_target(namespace, bucket, work_dir, manifest_path):
    manifest_path = Path(manifest_path)
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("status") != "PILOT_PASS" or manifest["bucket"] != bucket:
        raise ValueError("verified pilot manifest for this bucket is required")
    target = manifest["target_bytes"]
    prefix = manifest["prefix"]
    seed = manifest["seed"]
    position = manifest["records"]
    total_bytes = manifest["physical_bytes"]
    objects = manifest["objects"]
    events = iter(generate(_config(target, seed)))
    for _ in range(position):
        next(events)
    started = time.monotonic()
    while total_bytes < target:
        _free_space(work_dir)
        path = work_dir / f"part-{len(objects):06d}.jsonl"
        part = write_partition(
            events, position, min(PART_BYTES, target - total_bytes), path
        )
        name = f"{prefix}/{path.name}"
        upload_started = time.monotonic()
        _upload(namespace, bucket, name, path, part)
        part["upload_seconds"] = time.monotonic() - upload_started
        path.unlink()
        part["name"] = name
        objects.append(part)
        position += part["records"]
        total_bytes += part["bytes"]
        print(
            json.dumps(
                {
                    "phase": "full",
                    "object": len(objects),
                    "records": position,
                    "physical_bytes": total_bytes,
                }
            ),
            flush=True,
        )
    inventory = _inventory(namespace, bucket, prefix)
    expected = {part["name"]: part["bytes"] for part in objects}
    if inventory != expected or sum(inventory.values()) < target:
        raise ValueError(
            "final remote inventory differs from uploaded partition manifest"
        )
    sample = work_dir / "remote-sample-final.jsonl"
    sample_result = _sample_readback(
        namespace, bucket, objects[-1]["name"], objects[-1], sample
    )
    manifest.update(
        status="PASS",
        physical_bytes=sum(inventory.values()),
        records=position,
        continuation_elapsed_seconds=time.monotonic() - started,
        final_sample_readback=sample_result,
        work_dir_free_bytes_after=_free_space(work_dir),
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
    )
    final_path = work_dir / f"final-{manifest['prefix'].rsplit('-', 1)[1]}.json"
    final_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return final_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("pilot", "continue"))
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--work-dir", type=Path, default=Path(".build/oci-dataset"))
    parser.add_argument("--manifest", type=Path)
    args = parser.parse_args()
    if args.phase == "continue" and args.manifest is None:
        parser.error("--manifest is required for continue phase")
    result = (
        pilot(args.namespace, args.bucket, args.work_dir)
        if args.phase == "pilot"
        else continue_to_target(
            args.namespace, args.bucket, args.work_dir, args.manifest
        )
    )
    print(
        json.dumps(
            {
                "status": json.loads(result.read_text())["status"],
                "manifest": str(result),
            }
        )
    )


if __name__ == "__main__":
    main()
