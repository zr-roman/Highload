"""One aggregate per second per Matrix worker, including idle workers."""

import asyncio
import json
import os
import time
from collections import Counter
from contextlib import asynccontextmanager, contextmanager, suppress

enabled = os.getenv("MATRIX_AF_DIAGNOSTICS") == "1"
_counts: Counter[str] = Counter()
_second = int(time.time())


def rotate():
    global _second
    now = int(time.time())
    if now != _second:
        sample = {"second": _second, "pid": os.getpid(), "counts": dict(_counts)}
        _counts.clear()
        _second = now
        # One write keeps records from different workers together in the container log.
        os.write(1, ("AF_SAMPLE " + json.dumps(sample) + "\n").encode())


@contextmanager
def measure(mode: str):
    rotate()
    _counts[mode] += 1
    start = time.perf_counter_ns()
    try:
        yield
    finally:
        rotate()
        elapsed = (time.perf_counter_ns() - start) // 1000
        _counts["finished"] += 1
        _counts["us"] += elapsed
        _counts["maxUs"] = max(_counts["maxUs"], elapsed)


async def heartbeat():
    while True:
        start = time.monotonic()
        await asyncio.sleep(0.1)
        rotate()
        _counts["lagUs"] = max(_counts["lagUs"], int((time.monotonic() - start - 0.1) * 1e6))


@asynccontextmanager
async def monitor():
    task = asyncio.create_task(heartbeat())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
