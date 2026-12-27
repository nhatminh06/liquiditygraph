import json
import logging

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from liquiditygraph import telemetry


def test_prediction_span_is_exported_with_attributes_and_error():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    telemetry.configure(provider=provider)
    with telemetry.prediction_span("req-1", "4") as span:
        span.set_attribute("test.ok", True)
    with pytest.raises(AssertionError), telemetry.prediction_span("req-2", "4"):
        raise AssertionError("expected failure")
    spans = exporter.get_finished_spans()
    assert spans[0].name == "inference.predict"
    assert spans[0].attributes["liquiditygraph.request_id"] == "req-1"
    assert spans[0].parent is None
    assert spans[1].status.status_code.name == "ERROR"
    telemetry.shutdown()


def test_logging_instrumentor_injects_context(caplog):
    from opentelemetry.instrumentation.logging import LoggingInstrumentor

    provider = TracerProvider()
    telemetry.configure(provider=provider)
    LoggingInstrumentor().instrument(inject_trace_context=True)
    tracer = provider.get_tracer("test")
    with caplog.at_level(logging.INFO), tracer.start_as_current_span("request"):
        logging.getLogger("test.trace").info(json.dumps({"request_id": "r-1"}))
    record = caplog.records[-1]
    assert record.otelTraceID != "0"
    LoggingInstrumentor().uninstrument()
    telemetry.shutdown()
