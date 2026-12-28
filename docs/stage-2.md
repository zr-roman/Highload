# Stage 2: the bank emulator and call resilience

**English** | [Русский](stage-2.ru.md)

**Status: done.** [All stages](../README.md#stages).

The [bank emulator in Go](../src/bank-emulator) is an HTTP API with idempotency by `paymentId` and three kinds of failure: an error before the decision, a delayed response after the decision, and a client disconnect. Payments.Api calls it over HTTP: three call outcomes (approved, declined, unknown, the last one giving a 202 response), timeouts, retries and a circuit breaker through `Microsoft.Extensions.Http.Resilience`, and recovery of payments whose answer never arrived. The antifraud service, and canceling the authorization when it denies a payment, came at stage 4.
