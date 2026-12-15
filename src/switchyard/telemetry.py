"""OpenTelemetry tracing.

Traces flow end to end: POST /v1/jobs -> outbox row (trace headers stored with it) -> event bus
message headers -> worker span -> gateway HTTP call -> provider HTTP call. In Jaeger you can
follow one job item from the API request to the model provider.
"""

from __future__ import annotations

from opentelemetry import propagate, trace
from opentelemetry.context import Context

from .log import get_logger

log = get_logger(__name__)
tracer = trace.get_tracer("switchyard")

_configured = False


def setup_tracing(service_name: str, endpoint: str | None) -> None:
    """Export spans over OTLP/HTTP when an endpoint is configured; otherwise tracing is a no-op."""
    global _configured
    if _configured or not endpoint:
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{endpoint.rstrip('/')}/v1/traces")))
    trace.set_tracer_provider(provider)
    HTTPXClientInstrumentor().instrument()
    _configured = True
    log.info("tracing enabled", extra={"fields": {"otel_endpoint": endpoint, "service": service_name}})


def instrument_fastapi(app) -> None:
    if not _configured:
        return
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,readyz,metrics")


def inject_trace_headers() -> dict[str, str]:
    """W3C traceparent/tracestate for the current span, to store with an outbox row or message."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def extract_trace_context(headers: dict[str, str] | None) -> Context:
    return propagate.extract(headers or {})
