"""One OpenTelemetry trace per trip, across the web app, the workers and the agents.

The trace id is derived from the trip id, so all turns of a trip share one trace, even days
apart, and you can find it from the trip. It travels to the agents in the standard
``traceparent`` header. Spans are exported when ``OTEL_EXPORTER_OTLP_ENDPOINT`` is set.
Without the OpenTelemetry packages everything here does nothing.

Spans carry ids, states, tokens and cost, but no names and no message text.
"""
from __future__ import annotations

import hashlib
import os
from contextlib import contextmanager
from typing import Any, Iterator, Mapping, MutableMapping

try:
    from opentelemetry import propagate, trace
    from opentelemetry.trace import (NonRecordingSpan, SpanContext, Status, StatusCode, TraceFlags,
                                     set_span_in_context)
except ImportError:                                     # pragma: no cover
    trace = None                                        # type: ignore[assignment]


def trace_id_of(trip_id: str) -> str:
    return hashlib.sha256(f"trip:{trip_id}".encode()).hexdigest()[:32]


def setup(service: str) -> bool:
    """Start exporting spans, if an endpoint is configured."""
    if trace is None or not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return False
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    provider = TracerProvider(resource=Resource.create({"service.name": service}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    return True


def _trip_context(trip_id: str):
    trace_id = trace_id_of(trip_id)
    return set_span_in_context(NonRecordingSpan(SpanContext(
        int(trace_id, 16), int(trace_id[:16], 16), is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED))))


class _Span:
    def __init__(self, span: Any = None):
        self._span = span

    def set(self, **attributes: Any) -> None:
        if self._span is not None:
            for key, value in attributes.items():
                if value is not None:
                    self._span.set_attribute(f"travel.{key}", value)


@contextmanager
def span(name: str, *, trip_id: str | None = None, headers: Mapping[str, str] | None = None,
         **attributes: Any) -> Iterator[_Span]:
    """A span under the current one, or at the top of a trip's trace (``trip_id``), or
    continuing the caller's trace (``headers``)."""
    if trace is None:
        yield _Span()
        return
    context = None
    if trip_id:
        context = _trip_context(trip_id)
    elif headers is not None:
        context = propagate.extract({k.lower(): v for k, v in headers.items()})
    with trace.get_tracer("travel_a2a").start_as_current_span(
            name, context=context, record_exception=False, set_status_on_exception=False) as s:
        out = _Span(s)
        out.set(trip_id=trip_id, **attributes)
        try:
            yield out
        except BaseException as e:
            s.set_status(Status(StatusCode.ERROR, type(e).__name__))   # no text: may be personal
            raise


def inject(headers: MutableMapping[str, str]) -> None:
    if trace is not None:
        propagate.inject(headers)


def current_trace_id() -> str | None:
    if trace is None:
        return None
    ctx = trace.get_current_span().get_span_context()
    return f"{ctx.trace_id:032x}" if ctx.is_valid else None
