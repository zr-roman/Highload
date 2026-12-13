"""Per-worker OTLP telemetry; disabled unless an exporter endpoint is configured."""

import os
import time
from contextlib import contextmanager

from opentelemetry import propagate
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics import NoOpMeterProvider
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import NoOpTracerProvider, SpanKind
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError, ResponseError, TimeoutError


class Telemetry:
    def __init__(self, tracer_provider=None, meter_provider=None):
        self.tracer_provider = tracer_provider or NoOpTracerProvider()
        self.meter_provider = meter_provider or NoOpMeterProvider()
        self.tracer = self.tracer_provider.get_tracer("antifraud")
        meter = self.meter_provider.get_meter("antifraud")
        self.requests = meter.create_counter(
            "antifraud.checks", description="Antifraud checks by transport and outcome"
        )
        self.decisions = meter.create_counter("antifraud.decisions", description="Antifraud decisions returned")
        self.failures = meter.create_counter("antifraud.failures", description="Antifraud failures by reason")
        self.redis_errors = meter.create_counter(
            "antifraud.redis.errors", description="Redis operation failures by operation and error type"
        )
        self.duration = meter.create_histogram("antifraud.check.duration", unit="ms", description="Check duration")

    @contextmanager
    def redis_operation(self, operation, transport):
        """Count only Redis failures at their origin and preserve the existing exception handling."""
        try:
            yield
        except RedisError as exc:
            if isinstance(exc, TimeoutError):
                error_type = "timeout"
            elif isinstance(exc, RedisConnectionError):
                error_type = "connection"
            elif isinstance(exc, ResponseError):
                error_type = "response"
            else:
                error_type = "other"
            self.redis_errors.add(1, {"transport": transport, "operation": operation, "error_type": error_type})
            raise

    @contextmanager
    def check(self, transport, carrier):
        started = time.monotonic()
        attributes = {"transport": transport}
        with self.tracer.start_as_current_span(
            "antifraud.check", context=propagate.extract(carrier), kind=SpanKind.SERVER, attributes=attributes
        ) as span:
            result = {"outcome": "error"}
            try:
                yield result
            finally:
                outcome = result["outcome"]
                span.set_attribute("antifraud.outcome", outcome)
                labels = {**attributes, "outcome": outcome}
                self.requests.add(1, labels)
                self.duration.record((time.monotonic() - started) * 1000, labels)

    def shutdown(self):
        if hasattr(self.meter_provider, "shutdown"):
            self.meter_provider.shutdown()
        if hasattr(self.tracer_provider, "shutdown"):
            self.tracer_provider.shutdown()


current = Telemetry()


def start():
    global current
    if not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", "antifraud")})
    ratio = float(os.getenv("OTEL_TRACES_SAMPLER_ARG", "0.01"))
    tracer_provider = TracerProvider(resource=resource, sampler=ParentBased(TraceIdRatioBased(ratio)))
    tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    meter_provider = MeterProvider(
        resource=resource, metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())]
    )
    current = Telemetry(tracer_provider, meter_provider)


def stop():
    global current
    old = current
    current = Telemetry()
    old.shutdown()
