"""Bounded OpenTelemetry setup for the inference API."""

import os
from contextlib import contextmanager
from threading import Lock

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, Status, StatusCode

_provider = None
_lock = Lock()


def configure(endpoint=None, exporter=None, *, provider=None):
    global _provider
    with _lock:
        if provider is not None:
            _provider = provider
            return provider
        if _provider is not None:
            return _provider
        endpoint = endpoint or os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        _provider = TracerProvider(
            resource=Resource.create({"service.name": "liquiditygraph-inference"})
        )
        if exporter is None and endpoint:
            exporter = OTLPSpanExporter(endpoint=endpoint, timeout=2)
        if exporter is not None:
            _provider.add_span_processor(
                BatchSpanProcessor(
                    exporter,
                    max_queue_size=256,
                    max_export_batch_size=32,
                    schedule_delay_millis=500,
                    export_timeout_millis=2000,
                )
            )
        return _provider


def shutdown(timeout_millis=5000):
    global _provider
    with _lock:
        if _provider is not None:
            _provider.force_flush(timeout_millis=timeout_millis)
            _provider.shutdown()
            _provider = None


def shutdown_provider(provider, timeout_millis=5000):
    if provider is not None:
        provider.force_flush(timeout_millis=timeout_millis)
        provider.shutdown()


def current_provider():
    return _provider


@contextmanager
def prediction_span(request_id, model_version):
    provider = current_provider()
    tracer = (provider or trace.get_tracer_provider()).get_tracer(
        "liquiditygraph.inference"
    )
    with tracer.start_as_current_span(
        "inference.predict",
        kind=SpanKind.INTERNAL,
        attributes={
            "liquiditygraph.request_id": request_id,
            "model.version": str(model_version),
        },
    ) as span:
        try:
            yield span
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            raise
