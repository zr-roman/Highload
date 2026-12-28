# payments-platform

**English** | [Русский](README.ru.md)

[![Backend CI](https://github.com/zr-roman/Highload/actions/workflows/backend-ci.yml/badge.svg)](https://github.com/zr-roman/Highload/actions/workflows/backend-ci.yml)

A high-load payments platform built from microservices: idempotent payment intake, a bank and an antifraud service, a double-entry journal in the Ledger, and payment history. The architecture is derived from measurements on PostgreSQL ([five experiments](docs/postgres-experiments.md)) and verified under load on a single laptop ([report](docs/load-testing.md)). The test stand is a laptop and a local Kubernetes cluster (k3d).

## Architecture

```mermaid
flowchart LR
    C["client / k6"] -->|"POST /payments + Idempotency-Key"| P["Payments.Api (C#)"]
    P -->|HTTP| B["bank emulator (Go)"]
    P -->|"HTTP or gRPC"| A["antifraud (Python)"]
    P -->|"payment status + outbox"| PG[("payments DB")]
    P -.->|"per-merchant limit"| R[("Redis")]
    A -.->|counters| R
    PG -->|OutboxRelay| K{{"Kafka"}}
    K -->|"payments.captured"| L["Ledger.Service (C#)"]
    L --> LG[("ledger DB")]
    K -->|"payments.captured, payments.finalized"| H["History.Service (C#)"]
    H --> M[("MongoDB")]
    K -->|"payments.captured, payments.finalized"| W["merchant webhooks (Go)"]
```

A payment is written before the bank is called, the bank and the antifraud are called with no open transaction, and the status and the outbox event change in a single SQL command. The details are in "Payment statuses" and "Key decisions" below. The diagram of the very first stage is in [docs/stage-1.md](docs/stage-1.md).

## Stages

| Stage | What was added | Status | Details |
|---|---|---|---|
| 1 | Payments.Api and Ledger.Service: idempotency, transactional outbox, batched double-entry bookkeeping, invariant checks | done | [stage-1](docs/stage-1.md) |
| 2 | Bank emulator in Go; timeouts, retries and a circuit breaker; recovery of stuck payments | done | [stage-2](docs/stage-2.md) |
| 3 | Hot merchant: a rate limiter in Redis, quotas, a dedicated bank pipeline, a salted key; Ledger chaos tests | done | [stage-3](docs/stage-3.md) |
| 4 | Antifraud in Python, a saga that cancels the authorization (void) | complete for the learning stand; load criteria not confirmed | [stage-4](docs/stage-4.md) |
| 5 | Payment history in MongoDB (History.Service), recovery and reconciliation | complete for the learning stand | [stage-5](docs/stage-5.md) |
| 6 | Merchant notifications in Go: webhooks with retries and a DLQ, driven by the final-status event from stage 5. | complete for the learning stand; load criteria not confirmed | [stage-6](docs/stage-6.md) |
| 7 | The ceiling of payment intake: micro-batches in Payments.Api, parallel partition writes in the Ledger, an end-to-end trace through Kafka | in progress | [stage-7](docs/stage-7.md) |

The headline result on a laptop (i5-8250U, 24 GB): payment intake sustains 1500 per second with a median p99 of 168 ms over three repeats ([report, 26 Dec 2026](docs/load-testing.md#stage-7-parallel-ledger-writers)). In this series the bank is a separate emulator service and the antifraud is a stub. The knee has not been found on the current code: 1500 is the top step of the series. At stage 1, when the bank was a stub inside Payments.Api, p99 at 1500 was 48 ms and the knee was between 1500 and 2000.

## Infrastructure and operations

| Topic | Document |
|---|---|
| The stand in Kubernetes (k3d) | [deploy/k8s/README.md](deploy/k8s/README.md) |
| Deployment through git (Argo CD); the images are built by [Backend CI](.github/workflows/backend-ci.yml) and [Frontend CI](.github/workflows/frontend-ci.yml) | [docs/gitops.md](docs/gitops.md) |
| Metrics, dashboards, alerts, node failure experiments | [docs/observability.md](docs/observability.md) |
| Network policies, pod restrictions, image verification | [docs/security.md](docs/security.md) |
| PostgreSQL in the cluster and failure of the primary | [docs/postgres-failover.md](docs/postgres-failover.md) |
| Kafka under the Strimzi operator and broker failure | [docs/kafka-failover.md](docs/kafka-failover.md) |
| Redis with Sentinel | [docs/redis.md](docs/redis.md) |
| React UI | [docs/frontend-scope.md](docs/frontend-scope.md), [frontend/README.md](frontend/README.md) |

## Quick start

You need Docker Desktop, the .NET 10 SDK, Go 1.25 for the webhook service (Go 1.24 is enough for the bank emulator), Python 3.12 with [uv](https://docs.astral.sh/uv/), and PostgreSQL on port 5433. The services take the Postgres password from `pgpass.conf`; step 2 in [docs/running.md](docs/running.md#running-the-stand-windows-powershell) shows how to create it. The first two commands are one-time; each of the others runs in its own PowerShell window.

```powershell
docker compose up -d                                    # Kafka, Redis, MongoDB, telemetry dashboard
$env:PGPORT = "5433"; psql -U postgres -f db\create-databases.sql   # databases, once
cd src\bank-emulator; go run .                          # bank emulator, port 5300
cd src\antifraud-service; uv sync; uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
dotnet run --project src\Ledger.Service
dotnet run --project src\Payments.Api
dotnet run --project src\History.Service                # stage 5, optional
```

The first payment and the merchant's balance:

```powershell
$body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
$headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
Invoke-RestMethod -Method Post -Uri http://localhost:5100/payments -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:5200/balances/merchants/42
```

Telemetry is at http://localhost:18888. The tests run with `dotnet test` (Docker must be running). Bank and antifraud stubs, k6 load, a second Ledger instance and stopping the stand are covered in [docs/running.md](docs/running.md); test coverage is described in [docs/testing.md](docs/testing.md).

## Payment statuses

The payment status is also the state of the saga ([`PaymentSaga`](src/Payments.Api/Payments/PaymentSaga.cs)): each step is recorded before the next one starts, so a crashed process leaves the payment at the point from which recovery will continue it.

```mermaid
stateDiagram-v2
    [*] --> created: POST /payments
    created --> authorized: bank approved
    created --> voided: bank does not know the payment (recovery, void at the bank) or has already cancelled the authorization
    created --> declined: bank declined
    authorized --> captured: antifraud allowed or fail open
    authorized --> voided: antifraud refused, void at the bank
    captured --> [*]: outbox, Kafka, Ledger
    voided --> [*]
    declined --> [*]
```

- **`created` and `authorized`: the payment is in progress.** It sits in the `pending_payments` recovery queue; the client got a 202 and learns the outcome through `GET /payments/{id}`. A payment stays in `created` if the bank did not answer. It stays in `authorized` if the antifraud did not answer and the payment is 500 ₽ or more or is being checked by recovery, or if the bank did not answer the void. On the Kubernetes stand, a payment that is in progress for more than 5 minutes raises the `PaymentsStuckInCreated` or `PaymentsStuckInAuthorized` alert.
- **Recovery continues from the recorded status.** From `created` it asks the bank for its decision instead of authorizing again. If there is no decision (404), the payment becomes `voided`, and only then does a void go to the bank: an authorization that reaches the bank later will not place a hold. From `authorized` it goes to the antifraud, which answers a repeated check with its stored decision. Only a payment under 500 ₽ (`Antifraud:FailOpenBelowAmount`) is captured without a check (fail open), and only within the request: in the background no client is waiting.
- **`captured`, `declined` and `voided` are final.** Only `captured` reaches the outbox and then the Ledger. With `declined` and `voided` no money has moved: the hold at the bank was released or never placed. There is one temporary exception: for a payment cancelled by recovery, the void may not have reached the bank yet, and until the bank answers the payment stays in the recovery queue.
- **`created` → `voided`** is a rare case: either the authorization never reached the bank and recovery cancelled the payment itself, or the bank answered that the authorization of this payment had already been cancelled.

## Guarantees and their cost

- **No double charge.** *(stage 1)* The unique key `(merchant_id, idempotency_key)` decides who was first, and a fingerprint of the request body tells a retry from a client error.
- **Without an answer from the bank a payment is neither declined nor captured blindly.** *(stage 2)* The bank may have approved the payment, or may never have received the request, so the payment stays in `created` and the client gets a 202.
- **A payment does not get stuck in `created` or `authorized`.** *(stages 2 and 4)* Recovery picks up payments older than 30 seconds and runs every 10 seconds. If the bank and the antifraud are answering, the final status appears no later than 40 seconds after the payment was created; if the bank or the antifraud is down, it appears in the first pass after the service answers again. The exception is a payment whose processing fails every time (item 7 in the [backlog](docs/backlog.md)). The cost: all this time the client sees a 202 and learns the outcome through `GET /payments/{id}`.
- **An antifraud refusal does not leave the buyer's money on hold.** *(stage 4)* The saga cancels the authorization at the bank (void). If the bank did not answer the void, the payment waits in `authorized` and recovery repeats the void. The cost: the hold stays until the bank answers.
- **A payment event is not lost.** *(stage 1)* The outbox row is written in the same command as the status change. The relay deletes it only after Kafka has acknowledged it (`acks=all`).
- **A payment is not counted twice.** *(stage 1)* A redelivery, or a batch repeated after a failure, changes nothing: `processed_payments` skips payments that are already accounted for.
- **The money adds up.** *(stage 1)* `/invariants` checks the double entry, that balances match the postings, and that all balances sum to zero. Each of the three checks catches a fault that the other two miss (journal tests): a posting recorded against someone else's payment is caught only by the first; money moved between balances without postings, only by the second; postings of an account that has no row in `accounts`, only by the third, because the postings deliberately have no foreign key to `accounts`. What the checks do not see is a payment posted twice: six postings also sum to zero, and the balances match them. `processed_payments` and `DISTINCT ON` in the batch protect against that, and only a reconciliation with Payments.Api can detect it, as in the end-to-end tests (item 2 in the [backlog](docs/backlog.md)).
- **A hot merchant does not disturb the others.** *(stage 3)* Above its limit it gets a 429 with `Retry-After`, while the other merchants get no 429 at all, and their p99 is the same as under an even load of the same volume: 209 ms against 202 at 1000 payments per second, of which 90% belong to a hot merchant with a quota of 1000 per second. The journal does not fall behind because of it either: the lag of the other partitions is at most 92 messages, as without the skew, and after the load the journal catches up within a second ([stage 3 results](docs/load-testing.md)). If the bank fails for a large merchant, only that merchant's circuit breaker opens: the others get 0% of 202 responses, whereas with a shared breaker it was 99.9%. The cost is a 429 above the quota: the merchant's client must retry according to `Retry-After`. And while Redis is not answering, each instance counts the limit on its own (see [Known limitations](docs/limitations.md)).
- **The payment history in MongoDB does not uphold any guarantee** (stage 5). It holds a copy of finalized payments for reading a merchant's list: one document per payment, with `_id` = payment id, built from the `payments.captured` and `payments.finalized` events. Double-charge protection, the outbox, status transitions and journal postings stay in PostgreSQL. If the history lags behind or is lost, payments are accepted and captured as before and the history is filled in again: a repeated event writes the same document, and a backfill from PostgreSQL brings back payments that are no longer in Kafka (it keeps events for an hour). The cost is eventual consistency: a newly captured payment appears in the history with a lag, which History.Service measures. A profile of 5 POST/s and 10 reads/s was accepted as sufficient for a learning stage: an estimated p99 below 5 s was obtained in three repeated runs. Other loads are not confirmed ([stage-5](docs/stage-5.md)).
- **A slow Ledger partition does not delay its neighbours.** *(stage 7)* Each partition has its own writer, so a stuck write holds up only its own partition while the others keep writing and committing. At 1500 payments per second, 90% of which went to one deliberately slowed partition, the others were 7 messages behind instead of 1399 ([report, 26 Dec 2026](docs/load-testing.md#stage-7-parallel-ledger-writers), one repeat each). The cost: up to 40,000 unwritten messages in memory and, in normal operation, up to eight database connections per instance. If the database is silent while partitions are revoked again and again, there can be more ([limitations](docs/limitations.md)). There is one offset commit for all partitions, and until Kafka answers it nothing new is read. During a rebalance a partition that is being revoked usually manages to finish writing and commit its batch, and then the batch is not read again. If it does not manage within 2 s, the command is aborted (if the database does not respond to the cancellation either, the partition waits up to 3 s more), and whatever was not written is written by the next owner. All this time, and while the offsets are being committed, the group reads no new messages.
- **The Ledger balance lags behind the payment**: *(stage 1)* by tens of milliseconds in normal operation (the relay plus filling a batch). This is deliberate eventual consistency, which is fine for a merchant balance. Under overload the lag grows, on the stand up to hundreds of thousands of events, while the outbox works as a buffer and drains after the peak without losses ([report](docs/load-testing.md)).

## How to read the code

1. [`src/Contracts`](src/Contracts): the `PaymentCaptured` event and the topic. The message key is merchantId, so all payments of a merchant land in one partition. For a large merchant, a salt taken from paymentId is added to the key, and its payments spread over all partitions (`Topics.PaymentsCapturedKey`).
2. [`Payments.Api/Payments/PaymentEndpoints.cs`](src/Payments.Api/Payments/PaymentEndpoints.cs): payment intake: the write in `created`, the saga, the 201 or 202 response, and handling of a retry by idempotency key.
3. [`Payments.Api/Payments/PaymentSaga.cs`](src/Payments.Api/Payments/PaymentSaga.cs): the payment saga: bank, antifraud, capture or cancellation of the authorization. The same code serves the request and recovery (see "Payment statuses").
4. [`Payments.Api/Payments/PaymentStore.cs`](src/Payments.Api/Payments/PaymentStore.cs): all of the service's SQL. Each method is one command: one round trip to the database and one implicit transaction.
5. [`Payments.Api/Outbox/OutboxRelay.cs`](src/Payments.Api/Outbox/OutboxRelay.cs): publishing to Kafka without an open transaction, with a leader chosen through an advisory lock.
6. [`Payments.Api/Recovery/PaymentRecovery.cs`](src/Payments.Api/Recovery/PaymentRecovery.cs): recovery of stuck payments: it continues the saga from the recorded status (`PaymentSaga.ContinueAsync`), the same code the endpoint uses.
7. [`Ledger.Service/Consuming/PaymentsConsumer.cs`](src/Ledger.Service/Consuming/PaymentsConsumer.cs) and [`PartitionWriter.cs`](src/Ledger.Service/Consuming/PartitionWriter.cs): one consumer and a separate writer for each partition: batches, pausing a partition that falls behind, committing offsets after the write, behaviour during a rebalance.
8. [`Ledger.Service/Ledger/LedgerWriter.cs`](src/Ledger.Service/Ledger/LedgerWriter.cs): one SQL command per batch: deduplication, postings, balances.
9. [`Ledger.Service/Ledger/LedgerQueries.cs`](src/Ledger.Service/Ledger/LedgerQueries.cs): the invariants: money neither appeared nor disappeared.
10. [`src/Platform`](src/Platform): telemetry, the database schema, topic creation.

## Key decisions

The eleven main ones. All decisions, with their place in the code, are in [docs/decisions.md](docs/decisions.md).

| Stage | Decision | Why |
|---|---|---|
| 1 | The payment is written before the bank is called | If the process crashes, the payment stays in `created` and can be carried through to the end |
| 1 | The bank and the antifraud are called with no open transaction | A waiting transaction holds back the xmin horizon and slows everyone down (experiment 2) |
| 1 | The status and the outbox change in one command | Atomic, one round trip to the database; the event is written only if the status actually changed |
| 1 | One writer per partition; per-partition sub-accounts for merchants, clearing and fees | No queues for hot rows (experiments 4 and 5). A merchant's balance is the sum of its sub-accounts, `merchant:{id}:p{partition}`; the balance query also includes the `merchant:{id}` account, where the journal used to write: postings are not rewritten |
| 7 | The partitions of a Ledger instance are written in parallel, while the offsets are committed by a single read loop | Previously one lagging partition delayed all of them. A partition moves to another instance with its batch written and committed or, if the batch did not finish within 2 s, with its command aborted. A late writer cannot hand over its offset, so the offset will not move backwards. An ownership check before the write is not needed: `processed_payments` filters out the repeat |
| 3 | A large merchant's message key is salted: `merchantId:n`, where n is the last byte of paymentId modulo 8 | A partition belongs entirely to one Ledger instance, so a second instance does not help a hot merchant (stage 3, step 7). With the salt, its flow is shared by all partitions and all instances. The merchant's eight keys land in eight different partitions: the librdkafka partitioner takes the CRC32 of the key modulo 8, and the keys differ only in the three lowest bits of the last byte. The cost is the order of the merchant's events across partitions: the journal does not need it, since balances are sums. A large merchant is one that has its own quota, the same rule as for the dedicated bank pipeline |
| 1 | Offsets are committed after the write, and `processed_payments` filters out repeats | Kafka delivers at least once, but a payment is counted exactly once |
| 2 | Without an answer from the bank the payment stays in `created` and the client gets a 202 | The bank may have approved the payment: a decline would leave the client's money blocked, and a blind capture could capture a declined payment |
| 4 | The saga is orchestrated in Payments.Api rather than choreographed through Kafka | All steps belong to one payment, and its status shows at once where the saga stopped. The bank is an HTTP API and will not subscribe to our events. Choreography will be needed for refunds: the Ledger will make reversing postings in response to an event |
| 4 | The antifraud checks the payment after the bank's approval, not before it: a deliberate learning trade-off | This gives the saga a compensation: a step that has already changed an external system (the hold at the bank) is rolled back with a void, and the stand shows all of its branches: a refusal, a void without an answer, continuation during recovery. In real systems fast rules usually run before the bank: their refusal costs nothing and leaves no hold. Checking after the authorization also exists there, for slow checks such as manual review or a heavy model: the money is reserved and the capture waits for the decision. Hence the direction for when the antifraud gets a model (["What is next"](src/antifraud-service/README.md)): rules before the bank, the model after it, with the same compensation. The cost of the current order is in "Known limitations" |
| 3 | The per-merchant limit is a token bucket in Redis shared by all instances: 200 payments per second with a burst of 400; above the limit, a 429 with `Retry-After` | Without a limit, a hot merchant with 90% of 1500 payments per second raised the p99 of the others to 758 ms, and k6 failed to send 15% of the payments; with the limit it is 126 ms ([report, stage 3](docs/load-testing.md)). The Lua script takes the time from Redis, not from the instances. A 429 rather than a queue: the client knows when to retry, and the stand does not accumulate waiting requests |

## Known limitations

- The database schema is changed by the same script that creates it at startup (`schema.sql`), without Flyway or EF Migrations: there are no schema versions and no history of applied steps.
- Only one currency is supported (RUB).
- The antifraud checks a payment after the bank's approval, so every payment it refuses costs two bank calls: an authorization and a void.
- Large merchants are set in the configuration by hand: the system does not find hot merchants on its own.
- Kafka retention on the stand is 1 hour and 64 MB per partition: if the Ledger falls further behind than that, events are deleted unread. The `processed_payments` table grows without cleanup.

The full list is in [docs/limitations.md](docs/limitations.md), and the improvement tasks are in [docs/backlog.md](docs/backlog.md).

## Documentation

| Document | About |
|---|---|
| [docs/running.md](docs/running.md) | The full local startup procedure, load runs, the stage 3 matrix |
| [docs/history-service.md](docs/history-service.md) | The history API, recovery (`--backfill`) and reconciliation (`--verify`) |
| [docs/testing.md](docs/testing.md) | What the tests cover and how they are built |
| [docs/decisions.md](docs/decisions.md) | All decisions: where in the code and why |
| [docs/limitations.md](docs/limitations.md), [docs/backlog.md](docs/backlog.md) | Limitations and improvement tasks |
| [docs/load-testing.md](docs/load-testing.md) | Load runs of all stages |
| [docs/postgres-experiments.md](docs/postgres-experiments.md) | Five experiments on PostgreSQL |
| [docs/antifraud-grpc-plan.md](docs/antifraud-grpc-plan.md) | Comparison of HTTP and gRPC in the antifraud |
| [docs/stage-1.md](docs/stage-1.md) … [stage-5.md](docs/stage-5.md), [stage-6.md](docs/stage-6.md) | What was done and measured at each stage; for stage 6, the plan |
| [docs/stage-6-exercises.md](docs/stage-6-exercises.md) | Results of the drills on the stand and the webhook reconciliation commands |

A new stage means one row in the "Stages" table and a link to the stage document. Everything else goes into `docs/`.
