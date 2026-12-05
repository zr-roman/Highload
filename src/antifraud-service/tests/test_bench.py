import asyncio
import json
from collections import Counter

import grpc
import pytest
from fastapi import FastAPI

from antifraud import bench
from antifraud.admission import CheckCapacity
from antifraud.grpc_service import grpc_listener, services
from antifraud.main import lifespan
from tests.test_api import REQUEST
from tests.test_grpc import grpc_request


def test_worker_counts_failure_and_idle_second(monkeypatch, capfd):
    monkeypatch.setattr(bench, "_second", 100)
    monkeypatch.setattr(bench, "_counts", Counter())
    monkeypatch.setattr(bench.time, "time", lambda: 100)
    with pytest.raises(ValueError), bench.measure("grpc"):
        raise ValueError
    for second in (101, 102):
        monkeypatch.setattr(bench.time, "time", lambda now=second: now)
        bench.rotate()
    active, idle = [json.loads(line.removeprefix("AF_SAMPLE ")) for line in capfd.readouterr().out.splitlines()]
    assert active["pid"] == idle["pid"]
    assert active["counts"]["grpc"] == active["counts"]["finished"] == 1
    assert idle["counts"] == {}


@pytest.fixture
def counts(monkeypatch):
    counters = Counter()
    monkeypatch.setattr(bench, "enabled", True)
    monkeypatch.setattr(bench, "_counts", counters)
    monkeypatch.setattr(bench, "rotate", lambda: None)
    return counters


async def test_lifespan_tracks_event_loop_lag_and_stops_monitor(counts, monkeypatch):
    tick = asyncio.Event()
    worker = None

    def on_tick():
        nonlocal worker
        worker = asyncio.current_task()
        tick.set()

    monkeypatch.setattr(bench, "rotate", on_tick)
    monkeypatch.setenv("ANTIFRAUD_GRPC_BIND", "127.0.0.1:0")
    app = FastAPI()
    app.state.capacity = CheckCapacity()
    async with lifespan(app):
        await asyncio.wait_for(tick.wait(), timeout=3)
        assert "lagUs" in counts and counts["lagUs"] >= 0
    assert worker is not None and worker.cancelled()


def test_http_check_is_measured(client, counts):
    assert client.post("/v1/checks", json=REQUEST).status_code == 200
    assert counts["http"] == counts["finished"] == 1
    assert counts["us"] == counts["maxUs"]


async def test_grpc_check_is_measured(redis, settings, counts):
    async with grpc_listener("127.0.0.1:0", redis, settings, CheckCapacity()) as port:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            reply = await services.AntifraudStub(channel).CheckPayment(grpc_request(), timeout=3)
            assert reply.payment_id == REQUEST["paymentId"]
    assert counts["grpc"] == counts["finished"] == 1
    assert counts["us"] == counts["maxUs"]
