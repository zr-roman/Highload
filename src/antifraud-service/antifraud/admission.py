"""Admission control: a worker process takes at most so many checks at once and refuses the rest at once.

Without it an overloaded process takes every request, and they queue in its event loop. Each still goes to Redis,
but the process gets to the answer later than ANTIFRAUD_REDIS_TIMEOUT_MS: the timeout fires, and the check that has
cost its processor ends in 503 all the same. The more overload, the more processor goes to checks already lost: at
1500 checks a second four processes gave about 70 decisions a second instead of the 1000 they give at 1000
(docs/load-testing.md, "Обвал за пределом мощности").

With the limit, a check over it gets 503 at once, without parsing the body and without Redis: the checks taken stay
within the budget, decisions a second stay near the capacity, and only the excess gets "outcome unknown" — in a
millisecond, not in hundreds. Payments.Api treats this 503 like any other: outcome unknown, one retry.

Why 8 by default: a check costs about 2 ms of processor, so eight checks in flight wait at most about 16 ms behind each
other — within the 20 ms Redis timeout and well within the 50 ms attempt of Payments.Api.
"""

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from antifraud import bench, telemetry

CHECKS_PATH = "/v1/checks"


class CheckCapacity:
    """Both listeners use the same counter on the worker's event loop."""

    def __init__(self) -> None:
        self.in_flight = 0

    def try_enter(self, limit: int) -> bool:
        if limit and self.in_flight >= limit:
            return False
        self.in_flight += 1
        return True

    def leave(self) -> None:
        self.in_flight -= 1


class AdmissionLimit:
    """Pure ASGI middleware, not BaseHTTPMiddleware: the refusal must cost as little as possible.

    The limit is read from app.state.settings (main.py sets it at startup), so the tests can set it per app. One counter
    per worker process: the event loop is single-threaded, and nothing awaits between the check and the increment.
    """

    def __init__(self, app: ASGIApp, capacity: CheckCapacity) -> None:
        self.app = app
        self.capacity = capacity

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] != CHECKS_PATH:
            await self.app(scope, receive, send)  # /healthz must answer even when the checks are full
            return

        carrier = {key.decode("latin-1").lower(): value.decode("latin-1") for key, value in scope["headers"]}
        with telemetry.current.check("http", carrier) as result:

            async def capture(message):
                if message["type"] == "http.response.start":
                    result["outcome"] = "success" if message["status"] < 400 else f"http_{message['status']}"
                await send(message)

            if bench.enabled:
                with bench.measure("http"):
                    await self._check(scope, receive, capture)
            else:
                await self._check(scope, receive, capture)

    async def _check(self, scope: Scope, receive: Receive, send: Send) -> None:
        settings = getattr(scope["app"].state, "settings", None)
        limit = settings.max_in_flight if settings else 0
        if not self.capacity.try_enter(limit):
            telemetry.current.failures.add(1, {"transport": "http", "reason": "overloaded"})
            response = JSONResponse(status_code=503, content={"error": "overloaded"})
            await response(scope, receive, send)
            return

        try:
            await self.app(scope, receive, send)
        finally:
            self.capacity.leave()
