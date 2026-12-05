import json
from collections import Counter

import pytest

from antifraud import bench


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
