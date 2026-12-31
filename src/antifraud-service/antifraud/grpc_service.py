import json
import os
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC

import grpc
from google.protobuf import timestamp_pb2
from redis.asyncio import Redis
from redis.exceptions import RedisError

from antifraud import bench, telemetry
from antifraud.admission import CheckCapacity
from antifraud.checker import check_payment
from antifraud.models import CheckRequest, Decision, MerchantClass
from antifraud.settings import Settings

# On Windows grpc_tools splits paths on backslashes, but protoc emits forward slashes.
if sys.platform == "win32":
    sys.modules.setdefault("google/protobuf/timestamp_pb2", timestamp_pb2)

# Generated once when this listener starts, from the same file Grpc.Tools compiles for Payments.Api.
messages, services = grpc.protos_and_services("antifraud/antifraud_v1.proto")
DECISIONS = {Decision.ALLOW: messages.DECISION_ALLOW, Decision.DENY: messages.DECISION_DENY}


class AntifraudService(services.AntifraudServicer):
    def __init__(self, redis: Redis, settings: Settings, capacity: CheckCapacity) -> None:
        self.redis = redis
        self.settings = settings
        self.capacity = capacity

    async def CheckPayment(self, request, context: grpc.aio.ServicerContext):
        carrier = {item.key: item.value for item in context.invocation_metadata() if isinstance(item.value, str)}
        with telemetry.current.check("grpc", carrier) as result:
            try:
                reply = await self._instrumented_check(request, context)
                result["outcome"] = "success"
                return reply
            except BaseException:
                result["outcome"] = "error"
                raise

    async def _instrumented_check(self, request, context):
        trace_id = next((item.value for item in context.invocation_metadata() if item.key == "x-matrix-attempt"), None)
        if trace_id and os.getenv("MATRIX_GRPC_TRACE") == "1":
            start = time.perf_counter_ns()
            trace(trace_id, "start", 0)
            try:
                with bench.measure("grpc"):
                    return await self._check(request, context)
            finally:
                trace(trace_id, "finish", (time.perf_counter_ns() - start) / 1_000_000)
        if bench.enabled:
            with bench.measure("grpc"):
                return await self._check(request, context)
        return await self._check(request, context)

    async def _check(self, request, context):
        if not self.capacity.try_enter(self.settings.max_in_flight):
            telemetry.current.failures.add(1, {"transport": "grpc", "reason": "overloaded"})
            await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "overloaded")
        try:
            try:
                if not request.HasField("created_at"):
                    raise ValueError("created_at is required")
                large = request.HasField("quota_per_second")
                check = CheckRequest(
                    payment_id=request.payment_id,
                    merchant_id=request.merchant_id,
                    amount=request.amount,
                    currency=request.currency,
                    created_at=request.created_at.ToDatetime(tzinfo=UTC),
                    merchant_class=MerchantClass.LARGE if large else MerchantClass.STANDARD,
                    quota_per_second=request.quota_per_second if large else None,
                    quota_burst=request.quota_burst if request.HasField("quota_burst") else None,
                )
            except (ValueError, OverflowError) as error:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))

            result = await check_payment(check, self.redis, self.settings, transport="grpc")
            return messages.CheckPaymentReply(
                payment_id=str(result.payment_id),
                decision=DECISIONS[result.decision],
                score=result.score,
                reasons=result.reasons,
                model_version=result.model_version,
            )
        except RedisError:
            telemetry.current.failures.add(1, {"transport": "grpc", "reason": "redis"})
            await context.abort(grpc.StatusCode.UNAVAILABLE, "redis unavailable")
        finally:
            self.capacity.leave()


def trace(trace_id: str, phase: str, elapsed_ms: float) -> None:
    payload = {
        "id": trace_id,
        "phase": phase,
        "side": "server",
        "unixMs": time.time_ns() // 1_000_000,
        "elapsedMs": elapsed_ms,
        "pid": os.getpid(),
    }
    os.write(1, ("AF_TRACE " + json.dumps(payload) + "\n").encode())


@asynccontextmanager
async def grpc_listener(bind: str, redis: Redis, settings: Settings, capacity: CheckCapacity) -> AsyncIterator[int]:
    server = grpc.aio.server()
    services.add_AntifraudServicer_to_server(AntifraudService(redis, settings, capacity), server)
    port = server.add_insecure_port(bind)
    if not port:
        raise RuntimeError(f"Cannot bind antifraud gRPC listener to {bind}")
    await server.start()
    try:
        yield port
    finally:
        await server.stop(grace=1)
