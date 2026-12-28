# Stage 1: Payments.Api and Ledger.Service

**English** | [Русский](stage-1.ru.md)

**Status: done.** [All stages](../README.md#stages).

## What works

The list and the diagram also include later changes: the HTTP bank emulator from stage 2 and the salted key from stage 3. The stage 1 measurements below were made with an in-process bank stub.

- **Payments.Api (C#).** Payment intake with an idempotency key, the bank's decision (at stage 1 an in-process stub, at stage 2 an [emulator in Go](../src/bank-emulator) over HTTP), a transactional outbox, recovery of payments for which the bank gave no answer, a per-merchant request limit in Redis with a local fallback limit while Redis is failing.
- **Ledger.Service (C#).** A Kafka consumer, batched double-entry bookkeeping, merchant balances, invariant checks.
- **Infrastructure.** Kafka and the telemetry dashboard run in Docker; PostgreSQL and the services run natively.
- **Load.** A k6 scenario with an open model.

```
                POST /payments + Idempotency-Key
   k6 / client ─────────────────────► Payments.Api ───► bank emulator in Go (HTTP)
                                          │  1. INSERT of the payment in status 'created'
                                          │  2. bank call, with no open transaction
                                          │  3. UPDATE 'captured' + INSERT into the outbox, one SQL command
                                          ▼
                                     payments DB ──► OutboxRelay ──► Kafka: payments.captured
                                                                     8 partitions, key = merchantId,
                                                                     salted for a large merchant
                                                                          │
                                                                          ▼
                                                     Ledger.Service: a batch per partition, one writer,
                                                     one SQL command: deduplication, 3 postings
                                                     per payment, one upsert per account
                                                                          │
                                                                          ▼
                                                                      ledger DB
```

## Measurement results

Load testing of stage 1 on the laptop: [load-testing.md](load-testing.md).

- Payment intake sustains 1500 per second with p99 = 48 ms; the knee is between 1500 and 2000, and the ceiling is about 2000 at 94% processor load.
- The whole system, with no journal lag, sustains about 1500 per second; above that the outbox accumulates events and drains them after the peak.
- After an overload of up to 3000 per second, the reconciliation matched exactly: 1,553,112 payments both in the payments database and in the journal.
- The asynchronous part on the laptop was limited by Docker Desktop's port forwarding, which Windows kept at `Idle` priority.

## The PostgreSQL study behind the architecture

Five experiments on the same laptop: [postgres-experiments.md](postgres-experiments.md). The pgbench scenarios are in [bench/](../bench).

1. The periodic TPS drops were caused by autoanalyze of a large table: it holds a snapshot and prevents vacuum from cleaning the hot rows.
2. A long transaction that writes nothing reduced write throughput by 37–62%.
3. `idle_in_transaction_session_timeout` protects against such transactions, but `ALTER DATABASE` does not affect connections that are already open.
4. One hot row halves the throughput, and extra writers only make the queue for it longer.
5. Batches with one writer per partition gave 25–33 times more payments per second at the journal write step.

## Next

Running: [running.md](running.md), tests: [testing.md](testing.md), decisions: [decisions.md](decisions.md).
