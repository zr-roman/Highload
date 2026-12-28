# Stage 2: the bank emulator and call resilience

**English** | [Русский](stage-2.ru.md)

**Status: done.** [All stages](../README.md#stages).

The [bank emulator in Go](../src/bank-emulator) is an HTTP API with idempotency by `paymentId` and three kinds of failure: an error before the decision, a late answer after the decision, and a request cut off by the client. Payments.Api calls it over HTTP: three call outcomes (approved, declined, unknown, the last one giving a 202 response), timeouts, retries and a circuit breaker through `Microsoft.Extensions.Http.Resilience`, and recovery of payments whose answer never arrived. The antifraud, and cancelling the authorization when it refuses, were moved to stage 4.
