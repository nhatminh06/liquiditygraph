"""Local synthetic-model inference; immutable approved registry version per process."""

import asyncio
import json
import logging
import math
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import numpy as np
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from pydantic import BaseModel, ConfigDict, field_validator
from starlette.concurrency import run_in_threadpool
from threadpoolctl import threadpool_limits

from . import telemetry
from .ml import SCHEMA, load_artifact, probabilities

LOG = logging.getLogger("liquiditygraph.api")
if not LOG.handlers:
    LOG.addHandler(logging.StreamHandler())
LOG.setLevel(logging.INFO)


def preprocess(features):
    if set(features) != set(SCHEMA):
        raise ValueError("exact feature schema required")
    values = []
    for key in SCHEMA:
        value = features[key]
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError("finite numeric features required")
        if (
            key == "available_liquidity"
            or key.endswith(
                (".incoming", ".outgoing", ".transaction_count", ".volatility")
            )
        ) and value < 0:
            raise ValueError("invalid financial range")
        if key.endswith(".rejected_ratio") and not 0 <= value <= 1:
            raise ValueError("invalid rejection ratio")
        values.append(value)
    return values


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    schema_version: Literal[1]
    features: dict[str, float | int]

    @field_validator("features")
    @classmethod
    def valid_features(cls, value):
        preprocess(value)
        return value


class InstitutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    schema_version: Literal[1]
    institution_id: str

    @field_validator("institution_id")
    @classmethod
    def valid_institution(cls, value):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
            raise ValueError("invalid institution")
        return value


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    schema_version: Literal[1]
    rows: list[dict[str, float | int]]

    @field_validator("rows")
    @classmethod
    def valid_rows(cls, value):
        if not value:
            raise ValueError("empty batch")
        for row in value:
            preprocess(row)
        return value


class Prediction(BaseModel):
    schema_version: Literal[1] = 1
    probability: float
    predicted_stress: bool
    threshold: float
    model: str
    version: str
    horizon_seconds: int
    request_id: str
    provenance: str = "synthetic-model educational prediction"


class InstitutionPrediction(Prediction):
    institution_id: str
    simulation_id: str
    feature_id: str
    feature_timestamp: str
    materialized_timestamp: str
    feature_age_seconds: float
    expires_at: str


class BatchPrediction(BaseModel):
    schema_version: Literal[1] = 1
    predictions: list[Prediction]
    request_id: str


def postprocess(values, threshold, model_name, version, horizon_seconds, request_id):
    """Reusable prediction conversion, independent of HTTP request handling."""
    return [
        Prediction(
            probability=float(value),
            predicted_stress=bool(value >= threshold),
            threshold=threshold,
            model=model_name,
            version=str(version),
            horizon_seconds=horizon_seconds,
            request_id=request_id,
        )
        for value in values
    ]


def create_app(
    registry,
    model_name,
    version,
    download,
    max_batch=64,
    max_body=262144,
    max_concurrency=4,
    feature_store=None,
    telemetry_provider=None,
):
    if min(max_batch, max_body, max_concurrency) < 1:
        raise ValueError("positive limits required")
    state = {"payload": None, "metadata": None, "error": None}
    metrics = CollectorRegistry()
    requests = Counter(
        "lg_requests_total", "HTTP requests", ["endpoint", "status"], registry=metrics
    )
    durations = Histogram("lg_request_seconds", "HTTP duration", registry=metrics)
    inference = Histogram(
        "lg_inference_seconds", "Inference duration", registry=metrics
    )
    predictions = Counter("lg_predictions_total", "Predictions", registry=metrics)
    failures = Counter(
        "lg_inference_failures_total", "Inference failures", registry=metrics
    )
    inflight = Gauge("lg_inflight", "In-flight requests", registry=metrics)
    ready = Gauge("lg_model_ready", "Verified model ready", registry=metrics)
    slots = asyncio.Semaphore(max_concurrency)
    provider = (
        telemetry.configure(provider=telemetry_provider)
        if telemetry_provider
        else telemetry.configure()
    )

    @asynccontextmanager
    async def lifespan(app):
        LoggingInstrumentor().instrument(
            tracer_provider=provider,
            inject_trace_context=True,
            enable_log_auto_instrumentation=False,
        )
        with threadpool_limits(limits=1):
            try:
                if (
                    model_name
                    not in {"liquiditygraph-logistic", "liquiditygraph-histogram"}
                    or not str(version).isdigit()
                ):
                    raise ValueError("explicit approved model required")
                if registry == "bundle":
                    from .bundle import load_bundle

                    payload, metadata, identity = load_bundle(download)
                    if identity["model"] != model_name or identity["version"] != str(
                        version
                    ):
                        raise ValueError("approved bundle identity mismatch")
                else:
                    from .lifecycle import client, retrieve

                    path = retrieve(registry, version, model_name, download)
                    payload = load_artifact(path, trusted=True)
                    metadata = json.loads((path / "metadata.json").read_text())
                    api_client = client(registry)
                    record = api_client.get_model_version(model_name, str(version))
                    lineage = api_client.get_run(record.run_id).data.tags
                    if json.loads(
                        lineage.get("consumed_dataset", "null")
                    ) != metadata.get("consumed_dataset") or lineage.get(
                        "dataset_sha256"
                    ) != metadata.get("dataset_sha256"):
                        raise ValueError("registry dataset lineage mismatch")
                name = model_name.removeprefix("liquiditygraph-")
                threshold = payload["thresholds"][name]
                horizon = metadata["configuration"]["horizon_seconds"]
                if (
                    type(horizon) is not int
                    or horizon <= 0
                    or threshold != metadata["models"][name]["threshold"]
                ):
                    raise ValueError("invalid horizon or decision threshold")
                if (
                    payload["schema"] != SCHEMA
                    or not metadata.get("consumed_dataset")
                    or not 0 <= threshold <= 1
                ):
                    raise ValueError("unqualified serving metadata")
                state.update(
                    payload=payload, metadata=metadata, name=name, threshold=threshold
                )
                ready.set(1)
            except Exception:  # noqa: BLE001 - fail closed without exposing internals
                state["error"] = "model_unavailable"
                LOG.error(
                    json.dumps(
                        {
                            "error_category": "startup_qualification",
                            "model_version": str(version),
                        }
                    )
                )
            yield
            state["payload"] = None
            ready.set(0)
            if feature_store is not None:
                feature_store.close()
            LoggingInstrumentor().uninstrument()
            telemetry.shutdown_provider(provider)

    app = FastAPI(
        title="LiquidityGraph synthetic risk inference", version="1", lifespan=lifespan
    )
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=provider,
        excluded_urls="/healthz,/readyz,/metrics",
    )
    app.state.serving = state

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        return JSONResponse(
            {"error": "invalid_request", "request_id": request.state.request_id},
            status_code=422,
        )

    @app.middleware("http")
    async def protect(request, call_next):
        start = time.perf_counter()
        request.state.request_id = uuid.uuid4().hex
        request.state.batch_size = 0
        endpoint = (
            request.url.path
            if request.url.path
            in {
                "/healthz",
                "/readyz",
                "/v1/model",
                "/v1/predict",
                "/v1/predict/batch",
                "/v1/predict/institution",
                "/metrics",
                "/openapi.json",
                "/docs",
            }
            else "other"
        )
        trace_id = request.headers.get("traceparent", "").split("-")
        trace_id = trace_id[1] if len(trace_id) == 4 and len(trace_id[1]) == 32 else ""
        trace_id = trace_id if trace_id.strip("0") else uuid.uuid4().hex
        trace_id = trace_id.lower()
        acquired = False
        inflight.inc()
        try:
            response = None
            if endpoint.startswith("/v1/predict"):
                if slots.locked():
                    response = JSONResponse({"error": "busy"}, status_code=503)
                else:
                    await slots.acquire()
                    acquired = True
                    body = bytearray()
                    async for chunk in request.stream():
                        if len(body) + len(chunk) > max_body:
                            response = JSONResponse(
                                {"error": "request_too_large"}, status_code=413
                            )
                            break
                        body.extend(chunk)
                    request._body = bytes(body)
            if response is None:
                response = await call_next(request)
        except Exception:  # noqa: BLE001 - fail closed without exposing internals
            failures.inc()
            response = JSONResponse({"error": "internal_error"}, status_code=500)
        finally:
            if acquired:
                slots.release()
            inflight.dec()
        elapsed = time.perf_counter() - start
        requests.labels(endpoint, str(response.status_code)).inc()
        durations.observe(elapsed)
        response.headers["X-Request-ID"] = request.state.request_id
        response.headers["X-Trace-ID"] = trace_id
        active_context = trace.get_current_span().get_span_context()
        LOG.info(
            json.dumps(
                {
                    "request_id": request.state.request_id,
                    "trace_id": format(active_context.trace_id, "032x")
                    if active_context.is_valid
                    else None,
                    "span_id": format(active_context.span_id, "016x")
                    if active_context.is_valid
                    else None,
                    "traceparent": request.headers.get("traceparent", ""),
                    "endpoint": endpoint,
                    "status": response.status_code,
                    "duration_seconds": elapsed,
                    "model_version": str(version),
                    "batch_size": request.state.batch_size,
                    "error_category": "none"
                    if response.status_code < 400
                    else "request_failed",
                }
            )
        )
        return response

    @app.get("/healthz")
    def health():
        return {"status": "alive"}

    def model_ready():
        if state["payload"] is None:
            raise HTTPException(503, "model_unavailable")

    @app.get("/readyz")
    def readiness():
        model_ready()
        if feature_store is not None:
            from redis.exceptions import RedisError

            try:
                if not feature_store.client.ping():
                    raise HTTPException(503, "features_unavailable")
            except RedisError:
                raise HTTPException(503, "features_unavailable") from None
        return {"status": "ready"}

    @app.get("/v1/model")
    def metadata():
        model_ready()
        return {
            "schema_version": 1,
            "model": model_name,
            "version": str(version),
            "features": SCHEMA,
            "threshold": state["threshold"],
            "horizon_seconds": state["metadata"]["configuration"]["horizon_seconds"],
            "dataset_sha256": state["metadata"]["consumed_dataset"]["sha256"],
        }

    def infer(rows, request_id):
        start = time.perf_counter()
        tracer = provider.get_tracer("liquiditygraph.inference")
        with tracer.start_as_current_span("inference.predict") as span:
            span.set_attribute("liquiditygraph.request_id", request_id)
            span.set_attribute("model.version", str(version))
            span.set_attribute("inference.batch_size", len(rows))
            try:
                p = probabilities(
                    state["payload"]["models"][state["name"]],
                    np.array([preprocess(r) for r in rows]),
                )
                if not np.isfinite(p).all() or np.any((p < 0) | (p > 1)):
                    raise ValueError("invalid model output")
                elapsed = time.perf_counter() - start
                span.set_attribute("inference.duration_seconds", elapsed)
                inference.observe(elapsed)
                predictions.inc(len(rows))
                return postprocess(
                    p,
                    state["threshold"],
                    model_name,
                    version,
                    state["metadata"]["configuration"]["horizon_seconds"],
                    request_id,
                )
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(
                    trace.Status(trace.StatusCode.ERROR, type(exc).__name__)
                )
                raise

    @app.post("/v1/predict", response_model=Prediction)
    async def predict(body: PredictionRequest, request: Request):
        model_ready()
        request.state.batch_size = 1
        return (
            await run_in_threadpool(infer, [body.features], request.state.request_id)
        )[0]

    @app.post("/v1/predict/batch", response_model=BatchPrediction)
    async def batch(body: BatchRequest, request: Request):
        model_ready()
        if len(body.rows) > max_batch:
            raise HTTPException(413, "batch_too_large")
        request.state.batch_size = len(body.rows)
        return BatchPrediction(
            predictions=await run_in_threadpool(
                infer, body.rows, request.state.request_id
            ),
            request_id=request.state.request_id,
        )

    @app.post("/v1/predict/institution", response_model=InstitutionPrediction)
    async def institution(body: InstitutionRequest, request: Request):
        model_ready()
        if feature_store is None:
            raise HTTPException(503, "features_unavailable")
        from redis.exceptions import RedisError

        try:
            snapshot = await run_in_threadpool(feature_store.get, body.institution_id)
        except RedisError:
            raise HTTPException(503, "features_unavailable") from None
        except ValueError as exc:
            statuses = {
                "features_missing": 404,
                "features_stale": 409,
                "features_future": 409,
                "features_invalid": 422,
            }
            code = str(exc) if str(exc) in statuses else "features_invalid"
            raise HTTPException(statuses[code], code) from None
        request.state.batch_size = 1
        prediction = (
            await run_in_threadpool(
                infer, [snapshot["features"]], request.state.request_id
            )
        )[0]
        return InstitutionPrediction(
            **prediction.model_dump(),
            institution_id=body.institution_id,
            **{k: v for k, v in snapshot.items() if k != "features"},
        )

    @app.get("/metrics")
    def expose_metrics():
        return Response(
            generate_latest(metrics), media_type="text/plain; version=0.0.4"
        )

    return app


def app_factory():
    online_store = None
    if os.environ.get("LG_ONLINE_CONFIG"):
        from .online import from_config

        online_store = from_config(
            os.environ["LG_ONLINE_CONFIG"],
            expected_simulation=os.environ.get("LG_SIMULATION_ID"),
        )
    if os.environ.get("LG_REGISTRY") == "bundle":
        identity = json.loads(
            (
                Path(os.environ.get("LG_DOWNLOAD", "artifacts/serving-download"))
                / "bundle.json"
            ).read_text()
        )
        expected = os.environ.get("LG_EXPECTED_MODEL_SHA256")
        if expected and identity.get("sha256") != expected:
            raise ValueError("approved model identity mismatch")
        return create_app(
            "bundle",
            identity["model"],
            identity["version"],
            Path(os.environ.get("LG_DOWNLOAD", "artifacts/serving-download")),
            feature_store=online_store,
        )
    return create_app(
        os.environ["LG_REGISTRY"],
        os.environ["LG_MODEL"],
        os.environ["LG_VERSION"],
        Path(os.environ.get("LG_DOWNLOAD", "artifacts/serving-download")),
        max_batch=int(os.environ.get("LG_MAX_BATCH", "64")),
        max_body=int(os.environ.get("LG_MAX_BODY", "262144")),
        max_concurrency=int(os.environ.get("LG_CONCURRENCY", "4")),
        feature_store=online_store,
    )
