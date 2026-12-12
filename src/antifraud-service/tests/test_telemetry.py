import grpc
import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from antifraud import telemetry
from antifraud.admission import CheckCapacity
from antifraud.grpc_service import grpc_listener, services
from antifraud.main import app
from tests.test_grpc import grpc_request

REQUEST = {
    "paymentId": "0192f0c8-0000-7000-8000-000000000001",
    "merchantId": 42,
    "amount": 150000,
    "currency": "RUB",
    "createdAt": "2026-10-28T12:00:00Z",
}


def test_http_trace_inherits_parent_and_exports_check_metrics(monkeypatch, redis):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    exporter = InMemorySpanExporter()
    tracer = TracerProvider()
    tracer.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader])
    with TestClient(app) as client:
        monkeypatch.setattr(telemetry, "current", telemetry.Telemetry(tracer, meter))
        parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
        from antifraud.main import get_redis

        app.dependency_overrides[get_redis] = lambda: redis
        try:
            response = client.post("/v1/checks", json=REQUEST, headers={"traceparent": parent})
            bad = client.post("/v1/checks", json={})
            assert response.status_code == 200
            assert bad.status_code == 400
            spans = exporter.get_finished_spans()
            check = next(span for span in spans if span.name == "antifraud.check" and span.parent)
            assert f"{check.context.trace_id:032x}" == "0123456789abcdef0123456789abcdef"
            assert check.parent.span_id == int("0123456789abcdef", 16)
            assert any(span.name == "redis.velocity" and span.parent.span_id == check.context.span_id for span in spans)
            metrics = reader.get_metrics_data().resource_metrics[0].scope_metrics[0].metrics
            checks = next(metric for metric in metrics if metric.name == "antifraud.checks")
            outcomes = {point.attributes["outcome"]: point.value for point in checks.data.data_points}
            assert outcomes == {"success": 1, "http_400": 1}
        finally:
            app.dependency_overrides.clear()


async def test_grpc_trace_inherits_parent_and_counts_failures(monkeypatch, redis, settings):
    exporter = InMemorySpanExporter()
    tracer = TracerProvider()
    tracer.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(telemetry, "current", telemetry.Telemetry(tracer, meter))
    parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
    capacity = CheckCapacity()
    async with grpc_listener("127.0.0.1:0", redis, settings, capacity) as port:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            await services.AntifraudStub(channel).CheckPayment(
                grpc_request(), metadata=(("traceparent", parent),), timeout=3
            )
            capacity.in_flight = settings.max_in_flight
            with pytest.raises(grpc.aio.AioRpcError) as rejected:
                await services.AntifraudStub(channel).CheckPayment(grpc_request(), timeout=3)
            assert rejected.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    check = next(span for span in exporter.get_finished_spans() if span.name == "antifraud.check")
    assert f"{check.context.trace_id:032x}" == "0123456789abcdef0123456789abcdef"
    assert check.parent.span_id == int("0123456789abcdef", 16)
    metrics = reader.get_metrics_data().resource_metrics[0].scope_metrics[0].metrics
    checks = next(metric for metric in metrics if metric.name == "antifraud.checks")
    points = {point.attributes["outcome"]: point.value for point in checks.data.data_points}
    assert points == {"success": 1, "error": 1}
    failures = next(metric for metric in metrics if metric.name == "antifraud.failures")
    point = failures.data.data_points[0]
    assert point.attributes == {"transport": "grpc", "reason": "overloaded"}
    assert point.value == 1
    tracer.shutdown()
    meter.shutdown()
