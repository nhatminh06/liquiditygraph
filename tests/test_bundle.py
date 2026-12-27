import hashlib
import json

import pytest

from liquiditygraph.bundle import load_bundle, prepare
from liquiditygraph.lifecycle import track
from liquiditygraph.ml import build_dataset, run_experiment


def test_bundle(tmp_path):
    bundle = tmp_path / "bundle"
    rows = build_dataset(42, runs_per_scenario=3, points=4)
    data = tmp_path / "rows.jsonl"
    data.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))
    run_experiment(
        42,
        tmp_path / "training",
        runs_per_scenario=3,
        points=4,
        dataset=data,
        expected_sha256=hashlib.sha256(data.read_bytes()).hexdigest(),
        dvc_identity="isolated-bundle-test",
    )
    identity = track(tmp_path / "training", tmp_path / "registry")
    prepare(tmp_path / "registry", "liquiditygraph-logistic", "1", bundle)
    payload, metadata, identity = load_bundle(bundle)
    assert identity["version"] == "1" and payload["schema"] == metadata["schema"]
    with (bundle / "model.pkl").open("ab") as stream:
        stream.write(b"bad")
    with pytest.raises(ValueError):
        load_bundle(bundle)


@pytest.fixture
def release_source(tmp_path, monkeypatch):
    from pathlib import Path

    from liquiditygraph import bundle

    model = Path("artifacts/release/liquiditygraph-logistic-v1")
    blob = (model / "model.pkl").read_bytes()
    metadata = (model / "metadata.json").read_bytes()
    report = json.loads(metadata)
    run_id = "d" * 32
    source = f"mlflow-artifacts:/1/{run_id}/artifacts"
    approval = {
        "format": 1,
        "authorization": "build-trial",
        "registry": {
            "name": "approved-source",
            "version": "1",
            "run_id": run_id,
            "artifact_uri": source,
        },
        "serving": {"name": "liquiditygraph-logistic", "version": "1"},
        "model_sha256": hashlib.sha256(blob).hexdigest(),
        "metadata_sha256": hashlib.sha256(metadata).hexdigest(),
        "schema_sha256": hashlib.sha256(
            json.dumps(report["schema"], separators=(",", ":")).encode()
        ).hexdigest(),
        "dataset": report["consumed_dataset"],
        "logical_dataset_sha256": report["dataset_sha256"],
        "threshold": report["models"]["logistic"]["threshold"],
        "workflow": "approved-workflow",
    }
    record = {**approval["registry"], "source": source, "status": "READY"}
    run = {
        "info": {
            "run_id": run_id,
            "status": "FINISHED",
            "experiment_id": "1",
            "artifact_uri": source,
        },
        "data": {
            "tags": [
                {"key": "dataset_sha256", "value": approval["dataset"]["sha256"]},
                {"key": "workflow", "value": approval["workflow"]},
            ],
            "params": [{"key": "model_sha256", "value": approval["model_sha256"]}],
        },
    }
    calls = []
    objects = {"model.pkl": blob, "metadata.json": metadata}

    def fetch(url, limit):
        calls.append(url)
        if "/model-versions/get?" in url:
            return json.dumps({"model_version": record}).encode()
        if "/runs/get?" in url:
            return json.dumps({"run": run}).encode()
        return objects[url.rsplit("/", 1)[1]]

    monkeypatch.setattr(bundle, "_release_fetch", fetch, raising=False)
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(approval))
    return approval, path, record, run, objects, calls


def test_release_fetches_exact_registry_version_without_committed_model_fallback(
    release_source, tmp_path
):
    from liquiditygraph.bundle import prepare_release

    approval, path, _record, _run, objects, calls = release_source
    result = prepare_release(
        "http://127.0.0.1:15010", path, tmp_path / "out", "approved-source", "1"
    )
    assert result["run_id"] == approval["registry"]["run_id"]
    assert result["model"] == "liquiditygraph-logistic"
    assert result["source_registry"] == approval["registry"]
    assert (tmp_path / "out/model.pkl").read_bytes() == objects["model.pkl"]
    assert sum("model-versions/get?" in url for url in calls) == 2
    assert any("mlflow-artifacts/artifacts/1/" in url for url in calls)
    load_bundle(tmp_path / "out")


@pytest.mark.parametrize("field", ["version", "run_id", "source", "status"])
def test_release_rejects_wrong_registered_identity(release_source, tmp_path, field):
    from liquiditygraph.bundle import prepare_release

    _approval, path, record, _run, _objects, _calls = release_source
    record[field] = "unexpected"
    with pytest.raises(ValueError, match="registry identity"):
        prepare_release(
            "http://127.0.0.1:15010", path, tmp_path / "out", "approved-source", "1"
        )
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "failure",
    [
        "model_bytes",
        "metadata_bytes",
        "schema",
        "lineage",
        "threshold",
        "run_status",
        "tag",
        "parameter",
    ],
)
def test_release_fails_closed_before_build(
    release_source, tmp_path, failure, monkeypatch
):
    from liquiditygraph import bundle

    approval, path, _record, run, objects, _calls = release_source
    if failure in {"model_bytes", "metadata_bytes"}:
        objects["model.pkl" if failure == "model_bytes" else "metadata.json"] += (
            b"corrupt"
        )
    elif failure in {"schema", "lineage", "threshold"}:
        metadata = json.loads(objects["metadata.json"])
        if failure == "schema":
            metadata["schema"] = list(reversed(metadata["schema"]))
        elif failure == "lineage":
            metadata["consumed_dataset"]["sha256"] = "0" * 64
        else:
            metadata["models"]["logistic"]["threshold"] = 0.9
        objects["metadata.json"] = json.dumps(metadata).encode()
        approval["metadata_sha256"] = hashlib.sha256(
            objects["metadata.json"]
        ).hexdigest()
        path.write_text(json.dumps(approval))
    elif failure == "run_status":
        run["info"]["status"] = "RUNNING"
    elif failure == "tag":
        run["data"]["tags"][0]["value"] = "0" * 64
    else:
        run["data"]["params"][0]["value"] = "0" * 64
    # Unverified remote bytes must never be unpickled.
    monkeypatch.setattr(
        bundle, "load_bundle", lambda path: pytest.fail("unverified pickle loaded")
    )
    with pytest.raises(ValueError):
        bundle.prepare_release(
            "http://127.0.0.1:15010", path, tmp_path / "out", "approved-source", "1"
        )
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com",
        "http://127.0.0.1.evil.test",
        "http://user:secret@127.0.0.1:5000",
        "https://example.com",
        "http://127.0.0.1:5000/prefix",
    ],
)
def test_release_requires_private_loopback_transport(release_source, tmp_path, url):
    from liquiditygraph.bundle import prepare_release

    with pytest.raises(ValueError, match="loopback"):
        prepare_release(
            url, release_source[1], tmp_path / "out", "approved-source", "1"
        )
    assert not release_source[-1]


def test_release_refuses_existing_output_and_missing_approval_version(
    release_source, tmp_path
):
    from liquiditygraph.bundle import prepare_release

    output = tmp_path / "existing"
    output.mkdir()
    (output / "protected").write_text("preserve")
    with pytest.raises(ValueError):
        prepare_release(
            "http://127.0.0.1:15010", release_source[1], output, "approved-source", "1"
        )
    with pytest.raises(ValueError):
        prepare_release(
            "http://127.0.0.1:15010",
            release_source[1],
            tmp_path / "new",
            "approved-source",
            "latest",
        )
    assert (output / "protected").read_text() == "preserve"


def test_release_rechecks_registration_after_downloading(
    release_source, tmp_path, monkeypatch
):
    from liquiditygraph import bundle

    record = release_source[2]
    original = bundle._release_fetch

    def change_registration(url, limit):
        result = original(url, limit)
        if url.endswith("model.pkl"):
            record["status"] = "PENDING_REGISTRATION"
        return result

    monkeypatch.setattr(bundle, "_release_fetch", change_registration)
    with pytest.raises(ValueError, match="registry identity"):
        bundle.prepare_release(
            "http://127.0.0.1:15010",
            release_source[1],
            tmp_path / "out",
            "approved-source",
            "1",
        )
    assert not (tmp_path / "out").exists()


def test_release_transport_disables_proxies_redirects_and_oversized_downloads(
    monkeypatch,
):
    import io
    import urllib.request
    from types import SimpleNamespace

    from liquiditygraph.bundle import _release_fetch

    def build(*handlers):
        assert any(
            isinstance(h, urllib.request.ProxyHandler) and h.proxies == {}
            for h in handlers
        )
        redirect = next(
            h for h in handlers if isinstance(h, urllib.request.HTTPRedirectHandler)
        )
        with pytest.raises(ValueError, match="redirect"):
            redirect.redirect_request(None)
        return SimpleNamespace(open=lambda url, timeout: io.BytesIO(b"oversized"))

    monkeypatch.setattr(urllib.request, "build_opener", build)
    with pytest.raises(ValueError, match="size limit"):
        _release_fetch("http://127.0.0.1:15010", 1)


@pytest.fixture
def prepared_release_bundle(release_source, tmp_path):
    approval, approval_path, _record, _run, objects, _calls = release_source
    bundle = tmp_path / "prepared"
    bundle.mkdir()
    (bundle / "model.pkl").write_bytes(objects["model.pkl"])
    (bundle / "metadata.json").write_bytes(objects["metadata.json"])
    identity = {
        "dataset": approval["dataset"],
        "experiment_id": "1",
        "metadata_sha256": approval["metadata_sha256"],
        "model": approval["serving"]["name"],
        "run_id": approval["registry"]["run_id"],
        "sha256": approval["model_sha256"],
        "source_registry": approval["registry"],
        "version": approval["serving"]["version"],
    }
    (bundle / "bundle.json").write_text(json.dumps(identity))
    return approval, approval_path, bundle


def test_stage_prepared_release_bundle_verifies_registry_identity_and_lineage(
    prepared_release_bundle, tmp_path
):
    from liquiditygraph.bundle import stage_release_bundle

    approval, path, bundle = prepared_release_bundle
    result = stage_release_bundle(
        bundle,
        path,
        tmp_path / "staged",
        approval["registry"]["name"],
        approval["registry"]["version"],
    )
    assert result["source_registry"] == approval["registry"]
    assert result["dataset"] == approval["dataset"]
    assert (tmp_path / "staged/model.pkl").read_bytes() == (
        bundle / "model.pkl"
    ).read_bytes()


@pytest.mark.parametrize("field", ["model_sha256", "metadata_sha256", "schema_sha256"])
def test_stage_prepared_release_rejects_changed_approval_pins(
    prepared_release_bundle, tmp_path, field
):
    from liquiditygraph.bundle import stage_release_bundle

    approval, path, _bundle = prepared_release_bundle
    approval[field] = "0" * 64
    path.write_text(json.dumps(approval))
    with pytest.raises(ValueError):
        stage_release_bundle(
            prepared_release_bundle[2],
            path,
            tmp_path / "staged",
            approval["registry"]["name"],
            approval["registry"]["version"],
        )
    assert not (tmp_path / "staged").exists()


@pytest.mark.parametrize(
    "mutation",
    ["model", "metadata", "source", "version", "run", "dataset", "threshold"],
)
def test_stage_prepared_release_fails_closed_on_bundle_mutation(
    prepared_release_bundle, tmp_path, mutation, monkeypatch
):
    from liquiditygraph import bundle as module

    approval, path, prepared = prepared_release_bundle
    identity = json.loads((prepared / "bundle.json").read_text())
    if mutation == "model":
        (prepared / "model.pkl").write_bytes(
            (prepared / "model.pkl").read_bytes() + b"x"
        )
    elif mutation == "metadata":
        (prepared / "metadata.json").write_bytes(
            (prepared / "metadata.json").read_bytes() + b"x"
        )
    elif mutation == "source":
        identity["source_registry"]["name"] = "unapproved"
    elif mutation == "version":
        identity["version"] = "2"
    elif mutation == "run":
        identity["run_id"] = "0" * 32
    elif mutation == "dataset":
        identity["dataset"]["sha256"] = "0" * 64
    else:
        metadata = json.loads((prepared / "metadata.json").read_text())
        metadata["models"]["logistic"]["threshold"] = 0.9
        (prepared / "metadata.json").write_text(json.dumps(metadata))
        approval["metadata_sha256"] = hashlib.sha256(
            (prepared / "metadata.json").read_bytes()
        ).hexdigest()
        identity["metadata_sha256"] = approval["metadata_sha256"]
        path.write_text(json.dumps(approval))
    (prepared / "bundle.json").write_text(json.dumps(identity))
    monkeypatch.setattr(
        module, "load_bundle", lambda _: pytest.fail("unverified pickle loaded")
    )
    with pytest.raises(ValueError):
        module.stage_release_bundle(
            prepared,
            path,
            tmp_path / "staged",
            approval["registry"]["name"],
            approval["registry"]["version"],
        )
    assert not (tmp_path / "staged").exists()


def test_stage_prepared_release_rejects_extra_files_symlinks_and_existing_output(
    prepared_release_bundle, tmp_path
):
    from liquiditygraph.bundle import stage_release_bundle

    approval, path, prepared = prepared_release_bundle
    (prepared / "extra").write_text("not in the pinned bundle")
    with pytest.raises(ValueError):
        stage_release_bundle(
            prepared,
            path,
            tmp_path / "staged",
            approval["registry"]["name"],
            approval["registry"]["version"],
        )
    (prepared / "extra").unlink()
    model = prepared / "model.pkl"
    model.unlink()
    target = tmp_path / "outside-model"
    target.write_bytes(b"not a regular bundle member")
    model.symlink_to(target)
    with pytest.raises(ValueError):
        stage_release_bundle(
            prepared,
            path,
            tmp_path / "symlink-staged",
            approval["registry"]["name"],
            approval["registry"]["version"],
        )
    model.unlink()
    model.write_bytes(target.read_bytes())
    (tmp_path / "staged").mkdir()
    with pytest.raises(ValueError, match="unused output"):
        stage_release_bundle(
            prepared,
            path,
            tmp_path / "staged",
            approval["registry"]["name"],
            approval["registry"]["version"],
        )
