import hashlib
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest
from fastapi.testclient import TestClient
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from liquiditygraph.api import create_app
from liquiditygraph.lifecycle import track
from liquiditygraph.ml import (
    SCHEMA,
    build_dataset,
    load_artifact,
    matrix,
    probabilities,
    run_experiment,
)


@pytest.fixture(scope="module")
def serving(tmp_path_factory):
    root = tmp_path_factory.mktemp("api-model")
    rows = build_dataset(42, runs_per_scenario=3, points=4)
    dataset = root / "dataset.jsonl"
    dataset.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in rows))
    report = run_experiment(
        42,
        root / "model",
        runs_per_scenario=3,
        points=4,
        dataset=dataset,
        expected_sha256=hashlib.sha256(dataset.read_bytes()).hexdigest(),
        dvc_identity="isolated-test-dataset",
    )
    identity = track(root / "model", root / "registry")
    vector = matrix([rows[0]])[0].tolist()
    return root, identity, dict(zip(SCHEMA, vector, strict=True)), report


def test_api_parity(serving, tmp_path):
    root, identity, features, _report = serving
    app = create_app(
        root / "registry",
        "liquiditygraph-logistic",
        str(identity["versions"]["logistic"]),
        tmp_path,
    )
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/readyz").status_code == 200
        assert client.get("/v1/model").json()["version"] == str(
            identity["versions"]["logistic"]
        )
        response = client.post(
            "/v1/predict",
            json={"schema_version": 1, "features": features},
            headers={
                "traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
            },
        )
        assert response.status_code == 200
        assert response.headers["X-Trace-ID"] == "0123456789abcdef0123456789abcdef"
        payload = load_artifact(root / "model", trusted=True)
        expected = float(
            probabilities(payload["models"]["logistic"], [list(features.values())])[0]
        )
        assert response.json()["probability"] == expected
        assert response.json()["predicted_stress"] == (
            expected >= payload["thresholds"]["logistic"]
        )
        assert response.json()["threshold"] == payload["thresholds"]["logistic"]
        batch = client.post(
            "/v1/predict/batch",
            json={"schema_version": 1, "rows": [features, features]},
        )
        assert [r["probability"] for r in batch.json()["predictions"]] == pytest.approx(
            [expected, expected], abs=1e-14
        )
        assert "lg_predictions_total" in client.get("/metrics").text
        assert (
            client.post(
                "/v1/predict", json={"schema_version": 1, "features": {}}
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/v1/predict/batch", json={"schema_version": 1, "rows": []}
            ).status_code
            == 422
        )
        assert client.post("/v1/predict", content="{bad").status_code == 422


def test_unavailable(tmp_path):
    with TestClient(
        create_app(
            tmp_path / "missing", "liquiditygraph-logistic", "1", tmp_path / "download"
        )
    ) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/readyz").status_code == 503
        assert client.post(
            "/v1/predict", json={"schema_version": 1, "features": {}}
        ).status_code in (422, 503)


@pytest.mark.parametrize(
    "change",
    [
        {"extra": 1},
        {"available_liquidity": -1},
        {"utilization": "bad"},
        {"60.rejected_ratio": 2},
        {"60.volatility": float("inf")},
    ],
)
def test_invalid_features(serving, tmp_path, change):
    from pydantic import ValidationError

    from liquiditygraph.api import PredictionRequest

    features = {**serving[2], **change}
    with pytest.raises(ValidationError):
        PredictionRequest(schema_version=1, features=features)


def test_limits_failures_and_logs(serving, tmp_path, monkeypatch, caplog):
    import logging

    root, identity, features, _ = serving
    caplog.set_level(logging.INFO, logger="liquiditygraph.api")
    with TestClient(
        create_app(
            root / "registry",
            "liquiditygraph-logistic",
            str(identity["versions"]["logistic"]),
            tmp_path,
            max_batch=1,
            max_body=5000,
        )
    ) as client:
        assert (
            client.post(
                "/v1/predict/batch",
                json={"schema_version": 1, "rows": [features, features]},
            ).status_code
            == 413
        )
        assert client.post("/v1/predict", content="x" * 5001).status_code == 413
        monkeypatch.setattr(
            "liquiditygraph.api.probabilities",
            lambda *a: (_ for _ in ()).throw(RuntimeError("private path")),
        )
        response = client.post(
            "/v1/predict", json={"schema_version": 1, "features": features}
        )
        assert response.status_code == 500 and "private path" not in response.text
        logs = [
            json.loads(r.message)
            for r in caplog.records
            if r.name == "liquiditygraph.api"
        ]
        assert any(r.get("status") == 500 and r["batch_size"] == 1 for r in logs)


def test_corrupt_startup(serving, tmp_path, monkeypatch):
    root, _identity, _, _ = serving

    def corrupt(*args):
        path = tmp_path / "corrupt"
        path.mkdir()
        (path / "metadata.json").write_text("{}")
        (path / "model.pkl").write_bytes(b"bad")
        return path

    monkeypatch.setattr("liquiditygraph.lifecycle.retrieve", corrupt)
    with TestClient(
        create_app(root / "registry", "liquiditygraph-logistic", "1", tmp_path)
    ) as client:
        assert client.get("/readyz").status_code == 503


def test_admission_limit(serving, tmp_path, monkeypatch):
    import concurrent.futures
    import threading

    root, identity, features, _ = serving
    entered = threading.Event()
    release = threading.Event()
    from liquiditygraph.api import probabilities as original

    def slow(*args):
        entered.set()
        assert release.wait(5)
        return original(*args)

    monkeypatch.setattr("liquiditygraph.api.probabilities", slow)
    with (
        TestClient(
            create_app(
                root / "registry",
                "liquiditygraph-logistic",
                str(identity["versions"]["logistic"]),
                tmp_path,
                max_concurrency=1,
            )
        ) as client,
        concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool,
    ):
        future = pool.submit(
            client.post,
            "/v1/predict",
            json={"schema_version": 1, "features": features},
        )
        try:
            assert entered.wait(5)
            assert (
                client.post(
                    "/v1/predict", json={"schema_version": 1, "features": features}
                ).status_code
                == 503
            )
        finally:
            release.set()
        assert future.result().status_code == 200


def test_institution_endpoint_reuses_backend_and_has_explicit_errors(serving, tmp_path):
    from types import SimpleNamespace

    root, identity, features, _report = serving
    snapshot = {
        "features": features,
        "feature_id": "simulation-2:a:1",
        "feature_timestamp": "2026-01-01T00:00:00Z",
        "materialized_timestamp": "2026-01-01T00:00:01Z",
        "feature_age_seconds": 1.0,
        "simulation_id": "simulation-2",
        "expires_at": "2026-01-01T00:10:00Z",
    }
    store = SimpleNamespace(get=lambda bank: snapshot, close=lambda: None)
    app = create_app(
        root / "registry",
        "liquiditygraph-logistic",
        str(identity["versions"]["logistic"]),
        tmp_path,
        feature_store=store,
    )
    with TestClient(app) as client:
        online = client.post(
            "/v1/predict/institution", json={"schema_version": 1, "institution_id": "a"}
        )
        direct = client.post(
            "/v1/predict", json={"schema_version": 1, "features": features}
        )
        assert (
            online.status_code == 200
            and online.json()["probability"] == direct.json()["probability"]
        )
        assert online.json()["feature_timestamp"] == snapshot["feature_timestamp"]
        assert online.json()["simulation_id"] == "simulation-2"
        for code, status in [
            ("features_missing", 404),
            ("features_stale", 409),
            ("features_invalid", 422),
            ("features_future", 409),
        ]:

            def fail(bank, code=code):
                raise ValueError(code)

            store.get = fail
            response = client.post(
                "/v1/predict/institution",
                json={"schema_version": 1, "institution_id": "a"},
            )
            assert response.status_code == status and response.json()["detail"] == code
        import redis

        def unavailable(bank):
            raise redis.ConnectionError("secret backend details")

        store.get = unavailable
        assert (
            client.post(
                "/v1/predict/institution",
                json={"schema_version": 1, "institution_id": "a"},
            ).status_code
            == 503
        )
        assert (
            client.post(
                "/v1/predict/institution",
                json={"schema_version": 1, "institution_id": "bad:key"},
            ).status_code
            == 422
        )


def test_bundle_factory_rejects_unapproved_model_identity(tmp_path, monkeypatch):
    import json

    from liquiditygraph import api

    (tmp_path / "bundle.json").write_text(
        json.dumps(
            {"model": "liquiditygraph-logistic", "version": "1", "sha256": "a" * 64}
        )
    )
    monkeypatch.setenv("LG_REGISTRY", "bundle")
    monkeypatch.setenv("LG_DOWNLOAD", str(tmp_path))
    monkeypatch.setenv("LG_EXPECTED_MODEL_SHA256", "b" * 64)
    with pytest.raises(ValueError, match="approved model"):
        api.app_factory()


def test_online_readiness_requires_redis_connection():
    from types import SimpleNamespace

    from fastapi import HTTPException

    from liquiditygraph.api import create_app

    store = SimpleNamespace(client=SimpleNamespace(ping=lambda: False))
    app = create_app(
        "bundle", "liquiditygraph-logistic", "1", "/tmp", feature_store=store
    )
    app.state.serving["payload"] = object()
    readiness = next(route.endpoint for route in app.routes if route.path == "/readyz")
    with pytest.raises(HTTPException) as error:
        readiness()
    assert error.value.status_code == 503


def test_otlp_receiver_retrieves_inference_trace(serving, tmp_path):
    received = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            request = ExportTraceServiceRequest()
            request.ParseFromString(
                self.rfile.read(int(self.headers["Content-Length"]))
            )
            received.extend(
                span
                for resource in request.resource_spans
                for scope in resource.scope_spans
                for span in scope.spans
            )
            body = ExportTraceServiceResponse().SerializeToString()
            self.send_response(200)
            self.send_header("Content-Type", "application/x-protobuf")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    receiver = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
    thread = Thread(target=receiver.serve_forever, daemon=True)
    thread.start()
    provider = TracerProvider()
    provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(
                endpoint=f"http://127.0.0.1:{receiver.server_port}/v1/traces", timeout=2
            ),
            max_queue_size=16,
            max_export_batch_size=8,
        )
    )
    root, identity, features, _report = serving
    app = create_app(
        root / "registry",
        "liquiditygraph-logistic",
        str(identity["versions"]["logistic"]),
        tmp_path,
        telemetry_provider=provider,
    )
    trace_id = "0123456789abcdef0123456789abcdef"
    with TestClient(app) as client:
        response = client.post(
            "/v1/predict",
            json={"schema_version": 1, "features": features},
            headers={"traceparent": f"00-{trace_id}-0123456789abcdef-01"},
        )
        assert response.status_code == 200
        request_id = response.json()["request_id"]
    receiver.shutdown()
    receiver.server_close()
    thread.join(timeout=2)
    exported = {span.name: span for span in received}
    assert "GET /v1/predict" not in exported
    server = next(span for span in received if span.name.endswith("/v1/predict"))
    prediction = exported["inference.predict"]
    assert server.trace_id.hex() == trace_id
    assert prediction.trace_id == server.trace_id
    assert prediction.parent_span_id == server.span_id
    attrs = {
        item.key: item.value.string_value
        for item in prediction.attributes
        if item.value.HasField("string_value")
    }
    assert attrs["liquiditygraph.request_id"] == request_id
    evidence = Path(".build/m45r54-final")
    evidence.mkdir(parents=True, exist_ok=True)
    evidence = evidence / "receiver-evidence.json"
    evidence.write_text(
        json.dumps(
            {
                "trace_id": server.trace_id.hex(),
                "server_span_id": server.span_id.hex(),
                "prediction_span_id": prediction.span_id.hex(),
                "prediction_parent_span_id": prediction.parent_span_id.hex(),
                "request_id": request_id,
                "span_names": [span.name for span in received],
            },
            sort_keys=True,
        )
        + "\n"
    )


def test_two_apps_keep_providers_and_exporters_isolated(serving, tmp_path):
    root, identity, features, _report = serving
    outputs = []
    for _ in range(2):
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        app = create_app(
            root / "registry",
            "liquiditygraph-logistic",
            str(identity["versions"]["logistic"]),
            tmp_path,
            telemetry_provider=provider,
        )
        with TestClient(app) as client:
            result = client.post(
                "/v1/predict", json={"schema_version": 1, "features": features}
            )
            assert result.status_code == 200
        outputs.append((exporter.get_finished_spans(), result.json()["request_id"]))
    for spans, request_id in outputs:
        prediction = next(span for span in spans if span.name == "inference.predict")
        assert prediction.attributes["liquiditygraph.request_id"] == request_id
    assert outputs[0][0][0].context.trace_id != outputs[1][0][0].context.trace_id
    assert all(spans for spans, _ in outputs)
