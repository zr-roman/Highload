# Antifraud (Python)

**English** | [Русский](README.ru.md)

After the bank authorizes a payment, Payments.Api calls this service for a decision: `allow` or `deny`. The call is on the synchronous payment path, so what matters most here is the latency budget and the behavior under failures. A denial cancels the authorization at the bank: this is the stage 4 saga.

Python 3.15, FastAPI + uvicorn, Pydantic, `redis.asyncio`; tests with pytest, linting with ruff, dependencies with uv.

## API

**`POST /v1/checks`**

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "merchantId": 42, "amount": 150000, "currency": "RUB", "createdAt": "2026-10-28T12:00:00Z"}
```

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "decision": "allow", "score": 0.0, "reasons": [], "modelVersion": "rules-2"}
```

`decision` is `allow` or `deny`; `score` is the risk from 0 to 1; `reasons` are the codes of the rules that fired; `modelVersion` says which rules or model made the decision. The amount is in kopecks, and `createdAt` must have an offset.

A large merchant, one that has its own rate limit quota in Payments.Api, comes with its class and quota, the rate and the burst:

```json
{"paymentId": "...", "merchantId": 1, "amount": 150000, "currency": "RUB", "createdAt": "2026-10-28T12:00:00Z", "merchantClass": "large", "quotaPerSecond": 1000, "quotaBurst": 2000}
```

`merchantClass` is `standard` (default) or `large`; `quotaPerSecond` is required for `large` and forbidden for `standard`. `quotaBurst` is forbidden for `standard` too, but optional for `large`: a Payments.Api from before this field does not send it during a rollout. Quotas are stored only in Payments.Api and are not duplicated here.

The check is idempotent by `paymentId`: the decision is stored in Redis, and a repeated request gets it as is, even if the rules would now answer differently. So Payments.Api can safely retry a request after a timeout. This holds while Redis keeps the decision: after a data loss or the TTL the rules run again and may answer differently. Payments.Api does not rely on it for a denial: it writes the denial to its own database before the void.

Errors have the body `{"error": "..."}`, like those of the bank emulator:

- 400: an invalid request, an error on the Payments.Api side;
- 503 with `{"error": "overloaded"}`: the process is already working on `ANTIFRAUD_MAX_IN_FLIGHT` checks; this one is rejected at once, without Redis. For Payments.Api this is an "unknown outcome" too.
- 503: Redis is unavailable or did not answer within `ANTIFRAUD_REDIS_TIMEOUT_MS`. Without Redis there is neither a stored decision nor a counter, so an answer could not be trusted. For Payments.Api this is an "unknown outcome".

**`GET /healthz`**: 200 and `ok`.

## The velocity rule

At most N payments of one merchant per window, otherwise `deny` with the reason `velocity`.

- **The limit.** An ordinary merchant gets `ANTIFRAUD_VELOCITY_LIMIT` per `ANTIFRAUD_VELOCITY_WINDOW_SECONDS`. A large one gets floor(quota × window length) + burst: that is how much the token bucket of Payments.Api lets through in one window if it starts full. With 1000 per second, a burst of 2000 and a window of 60 s it is 62,000. Without `quotaBurst` in the request it is quota × window length. The bound is not exact ([limitations](../../docs/limitations.md)). A zero limit denies every payment of ordinary merchants, which is how canceling an authorization is tested. Large merchants are not affected: their limit is calculated from the quota.
- **The window** is fixed and based on the payment's `createdAt`, not on the time of the check. Payments that waited for a repeated check while the antifraud service was down are counted in their own windows and do not pile up in the current one. This works while the window's counter is alive: with the defaults, for any payment younger than 59 minutes (the counter's lifetime minus one window). An older payment may find no counter, and then the merchant gets up to one more limit for that window ([limitations](../../docs/limitations.md)). At the boundary of two windows up to two limits can pass, which is acceptable for a first rule.
- **One payment is one increment of the counter.** In one step a Lua script marks the payment with its number in the window and increments the counter. A duplicate that did not find a stored decision gets the same number and adds nothing. So the decision on a payment does not depend on how many times it was checked.
- **Keys:** `af:velocity:{merchantId}:{window number}` is the counter and `af:counted:{paymentId}` is the mark; both live for `ANTIFRAUD_VELOCITY_TTL_SECONDS`. The mark must not expire before the counter, otherwise a repeated check would count the payment twice. The decision is `af:decision:{paymentId}` and lives for `ANTIFRAUD_DECISION_TTL_SECONDS`.

## Settings

| Variable | Default | What it does |
|---|---|---|
| `ANTIFRAUD_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis for the counters and stored decisions |
| `ANTIFRAUD_VELOCITY_LIMIT` | 100 | the maximum number of payments of one ordinary merchant per window |
| `ANTIFRAUD_VELOCITY_WINDOW_SECONDS` | 60 | the length of the window in seconds |
| `ANTIFRAUD_VELOCITY_TTL_SECONDS` | 3600 | how long the window counter and the payment marks are kept; at least two windows |
| `ANTIFRAUD_DECISION_TTL_SECONDS` | 3600 | how long a decision is kept for repeated requests. Decisions take the most Redis memory of all the keys ([docs/redis.md](../../docs/redis.md#memory)) |
| `ANTIFRAUD_MAX_IN_FLIGHT` | 8 | how many checks a process takes at a time; the next one gets a 503 at once. 0 means no limit. Without it an overloaded process takes everything, checks run past the Redis timeout, and the number of decisions drops to almost zero ([docs/load-testing.md](../../docs/load-testing.md), "Collapse beyond capacity") |
| `ANTIFRAUD_REDIS_TIMEOUT_MS` | 20 | a Redis that did not answer within this time is considered unavailable: a 503 response. The timeout of one Payments.Api attempt is 50 ms locally and 150 ms in the k3d cluster |
| `ANTIFRAUD_DENY_MERCHANTS` | empty | the merchant range `FROM-TO` (inclusive) that the check always denies with the reason `test_merchant`; empty means there is none. In k3d the range `9900000000-9999999999` is reserved for the smoke test: the bank approves the payment, and the saga cancels the authorization and gets `voided` |

With an invalid value the service does not start.

On Windows a Redis timeout of 20 ms gives false 503s even without load: `asyncio` timeouts there are coarsened by a clock with a step of about 15.6 ms. For local measurements set `ANTIFRAUD_REDIS_TIMEOUT_MS=500` ([docs/load-testing.md](../../docs/load-testing.md), "Stage 4: antifraud, first measurement").

## Running

Once, install uv (it will also install Python 3.15):

```powershell
winget install --id=astral-sh.uv -e
```

On Windows, the first `uv sync` may require Visual Studio Build Tools with the C++ workload. For Python 3.15, uv builds Lupa from source when no wheel is available. Only the tests use Lupa.

Redis comes up together with Kafka: `docker compose up -d` in the repository root.

```powershell
cd src\antifraud-service
uv sync
uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 4
```

`--workers` sets several processes: because of the GIL one Python process occupies one core.

Check:

```powershell
$body = '{"paymentId":"0192f0c8-0000-7000-8000-000000000001","merchantId":42,"amount":150000,"currency":"RUB","createdAt":"2026-10-28T12:00:00Z"}'
Invoke-RestMethod -Method Post -Uri http://localhost:5400/v1/checks -ContentType "application/json" -Body $body
```

### Checking over gRPC

To compare the transports, start the antifraud service with two ports. In PowerShell from the repository root:

```powershell
cd src\antifraud-service
uv sync --locked
$env:ANTIFRAUD_GRPC_BIND = "127.0.0.1:5401"
uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
```

In another window, start Payments.Api from the repository root:

```powershell
$env:Antifraud__Mode = "Grpc"
dotnet run --project src\Payments.Api
```

Both transports use one Redis, the same rules and a common limit on concurrent checks. To compare with HTTP, set
`$env:Antifraud__Mode = "Http"` and restart only Payments.Api. `Http` is the default mode. The gRPC address is set
with `Antifraud__GrpcAddress` (`http://localhost:5401` locally, `http://antifraud:5401` in Kubernetes).
To check through `POST /payments`, start the bank and the rest of the platform as in [docs/running.md](../../docs/running.md). Use a new
`Idempotency-Key` for every new payment. The `payments.antifraud.decisions` metric shows the outcome of the check.

The contract is [antifraud_v1.proto](antifraud/antifraud_v1.proto), method `highload.antifraud.v1.Antifraud/CheckPayment`.
Both decisions, `allow` and `deny`, come with a successful RPC status. An input data error gives `INVALID_ARGUMENT`,
a Redis failure gives `UNAVAILABLE`, and an overload gives `RESOURCE_EXHAUSTED`. A retry uses the same `paymentId`.

## Tests and linter

```powershell
uv run pytest
uv run ruff check .
uv run ruff format .
```

The tests do not need a running Redis: they use fakeredis instead, an in-memory Redis with the same API. It runs Lua scripts through lupa, which is installed by `fakeredis[lua]` from the dev dependencies.

## Telemetry

If `OTEL_EXPORTER_OTLP_ENDPOINT` is set, every process sends metrics and spans over OTLP/gRPC. Without this variable the export is off. In Kubernetes the collector address and the service name are set in the Deployment, and the pod name is passed as `service.instance.id`. For a local run next to the Compose dashboard in PowerShell:

```powershell
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://localhost:4317"
$env:OTEL_SERVICE_NAME = "antifraud"
```

`antifraud.checks` counts incoming checks, and the histogram `antifraud.check.duration` records their duration in milliseconds, both by transport and processing outcome; `antifraud.decisions` counts the returned `allow` and `deny` decisions, and `antifraud.failures` counts overloads and Redis errors. The labels contain no payment or merchant IDs. The counters count calls, including repeated checks of one payment. The `antifraud.check` span inherits the W3C `traceparent` from HTTP or gRPC, and the nested spans `redis.decision.get`, `redis.decision.set` and `redis.velocity` show the Redis time. `/healthz` does not create a check span. Root traces are sampled with the probability `OTEL_TRACES_SAMPLER_ARG` (0.01 by default); the decision of a parent trace is preserved. If the collector is unavailable, checks keep working, but telemetry may be lost.

The `antifraud.redis.errors` counter (`antifraud_redis_errors_total` in Prometheus) details Redis errors by the labels `transport` (`http`, `grpc`), `operation` (`decision_get`, `decision_set`, `velocity`) and `error_type` (`timeout`, `connection`, `response`, `other`). It complements `antifraud.failures` rather than replacing it: one error can appear in both counters, and they must not be added up. Exception messages, addresses and Redis keys do not get into the labels. The `timeout` type includes both a connect timeout and a read timeout; the operation denotes the stage of the check, not necessarily an exact Redis command or a phase of the network connection. For `velocity`, a single stage includes both running the Lua script and possibly loading it.

For example, after a new image is deployed, the distribution of errors over five minutes can be viewed in Prometheus:

```promql
sum by (transport, operation, error_type) (increase(antifraud_redis_errors_total[5m]))
```

The absence of a series before the first error does not mean the absence of telemetry: check separately that `antifraud_checks_total` is arriving. A new series appears only after the first error; if the first export already contains several errors, `increase` will not see those from before the first stored point and may show zero. For a new series, also look at the absolute value of `antifraud_redis_errors_total` and the time it first appeared. The absolute counter covers the time since the process started, not the chosen interval; with restarts and export delays it cannot be taken as the exact number of errors in a run without checking.

In the Aspire Dashboard open `http://localhost:18888`, section Metrics, source `antifraud`; in Traces find `antifraud.check` or the identifier of the parent request. In the Kubernetes cluster the data also goes through the existing OpenTelemetry Collector to Prometheus. Collection and the effect of telemetry on the load depend on the configuration of the cluster and need a separate measurement.

## Structure

- `antifraud/main.py`: the FastAPI application, routes, Redis and settings at process start, 400 and 503 responses.
- `antifraud/models.py`: the contract: request and response, JSON in camelCase.
- `antifraud/checker.py`: the decision on a payment: idempotency by `paymentId` and the rules.
- `antifraud/velocity.py`: the velocity rule: the limit by merchant class, the window, the Lua counter script.
- `antifraud/features.py`: payment features shared by the service and model training.
- `antifraud/settings.py`: settings from environment variables.
- `tests/conftest.py`: common fixtures: settings, in-memory Redis, the application with a substituted Redis.
- `tests/test_api.py`: the contract over HTTP: a camelCase response, a repeated request, 400 for an invalid request, 503 without Redis.
- `tests/test_checker.py`: idempotency: a repeated request, simultaneous duplicates, the retention of a decision.
- `tests/test_velocity.py`: the velocity rule: limits of an ordinary and a large merchant, duplicates, windows.
- `tests/test_settings.py`: default values and refusing to start with invalid ones.

## What is next

1. A k6 measurement: p99 of at most 20 ms at 1000 RPS.
2. Compare the load with and without telemetry, and check the data in Prometheus after the rollout.
3. A model on top of the rules, as a separate stage.
