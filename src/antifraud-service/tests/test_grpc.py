from dataclasses import replace
from uuid import uuid4

import grpc
import pytest
from fakeredis import FakeAsyncRedis, FakeServer

from antifraud.admission import CheckCapacity
from antifraud.checker import check_payment
from antifraud.grpc_service import grpc_listener, messages, services
from antifraud.models import CheckRequest
from antifraud.settings import Settings
from tests.test_api import REQUEST


def grpc_request():
    req = messages.CheckPaymentRequest(
        payment_id=REQUEST["paymentId"], merchant_id=REQUEST["merchantId"], amount=REQUEST["amount"], currency="RUB"
    )
    req.created_at.FromJsonString(REQUEST["createdAt"])
    return req


async def test_http_decision_can_be_replayed_over_grpc(redis: FakeAsyncRedis, settings: Settings) -> None:
    settings = replace(settings, velocity_limit=1)
    stored = await check_payment(CheckRequest.model_validate(REQUEST), redis, settings)
    async with grpc_listener("127.0.0.1:0", redis, settings, CheckCapacity()) as port:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            client = services.AntifraudStub(channel)
            req = grpc_request()
            reply = await client.CheckPayment(req, timeout=3)
            assert reply.payment_id == str(stored.payment_id)
            assert reply.decision == messages.DECISION_ALLOW
            assert reply.score == stored.score and reply.model_version == stored.model_version

            req.payment_id = str(uuid4())
            denied = await client.CheckPayment(req, timeout=3)
            assert denied.decision == messages.DECISION_DENY
            assert list(denied.reasons) == ["velocity"]

            req.payment_id = str(uuid4())
            req.quota_per_second = 1000
            assert (await client.CheckPayment(req, timeout=3)).decision == messages.DECISION_ALLOW


async def test_burst_over_grpc_raises_the_limit_of_a_large_merchant_only(
    redis: FakeAsyncRedis, settings: Settings
) -> None:
    settings = replace(settings, velocity_window_seconds=1)
    async with grpc_listener("127.0.0.1:0", redis, settings, CheckCapacity()) as port:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            client = services.AntifraudStub(channel)
            req = grpc_request()
            req.quota_per_second = 1
            req.quota_burst = 1
            decisions = []
            for _ in range(3):
                req.payment_id = str(uuid4())
                decisions.append((await client.CheckPayment(req, timeout=3)).decision)
            assert decisions == [messages.DECISION_ALLOW, messages.DECISION_ALLOW, messages.DECISION_DENY]

            req.ClearField("quota_per_second")  # a burst without a quota: no such merchant
            with pytest.raises(grpc.aio.AioRpcError) as invalid:
                await client.CheckPayment(req, timeout=3)
            assert invalid.value.code() == grpc.StatusCode.INVALID_ARGUMENT


async def test_invalid_overloaded_and_unavailable_have_distinct_statuses(settings: Settings) -> None:
    capacity = CheckCapacity()
    settings = replace(settings, max_in_flight=1)
    server = FakeServer()
    async with FakeAsyncRedis(server=server, decode_responses=True) as redis:
        async with grpc_listener("127.0.0.1:0", redis, settings, capacity) as port:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                client = services.AntifraudStub(channel)
                req = grpc_request()
                req.ClearField("created_at")
                with pytest.raises(grpc.aio.AioRpcError) as invalid:
                    await client.CheckPayment(req, timeout=3)
                assert invalid.value.code() == grpc.StatusCode.INVALID_ARGUMENT

                assert capacity.try_enter(1)
                try:
                    with pytest.raises(grpc.aio.AioRpcError) as busy:
                        await client.CheckPayment(grpc_request(), timeout=3)
                    assert busy.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
                finally:
                    capacity.leave()

                server.connected = False
                with pytest.raises(grpc.aio.AioRpcError) as unavailable:
                    await client.CheckPayment(grpc_request(), timeout=3)
                assert unavailable.value.code() == grpc.StatusCode.UNAVAILABLE
                assert capacity.in_flight == 0


async def test_trace_correlates_grpc_attempt(redis, settings, monkeypatch, capfd):
    import json

    monkeypatch.setenv("MATRIX_GRPC_TRACE", "1")
    async with grpc_listener("127.0.0.1:0", redis, settings, CheckCapacity()) as port:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            await services.AntifraudStub(channel).CheckPayment(
                grpc_request(), metadata=[("x-matrix-attempt", "test-attempt")], timeout=3
            )
    events = [
        json.loads(line.removeprefix("AF_TRACE "))
        for line in capfd.readouterr().out.splitlines()
        if line.startswith("AF_TRACE ")
    ]
    assert [event["phase"] for event in events] == ["start", "finish"]
    assert all(event["id"] == "test-attempt" for event in events)
    assert events[1]["elapsedMs"] >= 0
