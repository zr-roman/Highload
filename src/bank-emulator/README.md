# Bank emulator (Go)

**English** | [Русский](README.ru.md)

An acquiring bank that Payments.Api calls over HTTP instead of the in-process `FakeAcquirer`. The emulator answers with a delay and can fail at a given rate: Payments.Api uses it to exercise timeouts, retries, the circuit breaker and recovery of payments whose answer never arrived.

Only the standard library of Go 1.24: `net/http` with routes by method and path, `log/slog`, `context`.

## API

**`POST /v1/authorizations`**: a decision on a payment.

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "merchantId": 42, "amount": 150000, "currency": "RUB"}
```

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "status": "approved", "authorizationCode": "798041", "decidedAt": "2026-10-21T20:09:32.287Z"}
```

`status` is `approved`, `declined` or `voided`; the bank issues an authorization code when it approves, and the code stays if the authorization is voided later. A decline, and a void recorded before any approval, has no code. The amount is in kopecks.

**`GET /v1/authorizations/{paymentId}`**: a decision already made: 200 with the same JSON, or 404 if there is no decision. The client uses it to learn the outcome of a payment whose answer did not reach it.

**`POST /v1/authorizations/{paymentId}/void`**: cancels an approved authorization: the bank releases the hold on the buyer's money. There is no body. Payments.Api calls it when the antifraud service denies a payment after the bank's approval (the stage 4 saga), and when recovery cancels a payment the bank does not know about (a timeout reversal).

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "status": "voided", "authorizationCode": "798041", "decidedAt": "2026-10-21T20:09:32.287Z", "voidedAt": "2026-10-21T20:09:32.401Z"}
```

| Decision at the bank | Response |
|---|---|
| approved | 200, the status becomes `voided` and `voidedAt` appears; the code and `decidedAt` stay |
| voided | 200, the same response as the first time, with the same `voidedAt` |
| declined | 409: there is nothing to cancel |
| no decision | 200: the cancellation is recorded, with a `voidedAt` and no authorization code. An authorization that arrives later will get `voided`, not an approval |

After a cancellation, `GET` and a repeated authorization with the same `paymentId` return `voided`: a retry cannot approve the payment again.

**`GET /healthz`**: 200 and `ok`.

| Code | When |
|---|---|
| 200 | the decision was made now or earlier |
| 400 | not JSON or invalid fields: an empty `paymentId`, `merchantId` or `amount` ≤ 0, a `currency` that is not three characters |
| 404 | `GET`: there is no decision for this payment |
| 409 | authorization: this `paymentId` has already arrived with different fields; void: the payment is declined |
| 500 | a simulated failure before the decision or before the cancellation |

## Behavior

**Idempotency by `paymentId`.** A repeated request with the same `paymentId` gets the same decision, so the client can safely retry requests. The same `paymentId` with different fields is a client error, 409; the stored decision does not change. The check, the decision and the write happen under a single mutex, so two simultaneous requests with one `paymentId` get one decision.

**Three kinds of failure are three different cases for the client:**

| Failure | What happens | What `GET` sees afterwards | What the client should do |
|---|---|---|---|
| An error before the decision (`BANK_ERROR_PERCENT`) | 500 at once, no decision | 404 | retry the request |
| A delayed response (`BANK_SLOW_PERCENT`) | the decision is made and stored, the response is delayed by `BANK_SLOW_MS` | 200 with the decision | do not charge a second time: a retry with the same `paymentId` returns the stored decision |
| The client disconnected during processing | the bank stops working on the request and decides nothing | 404 | retry the request |

A delayed response is the most dangerous case: the client got a timeout and does not know the outcome. Without the bank's idempotency, a retry would turn into a double charge.

**Failures of a cancellation are the same.** `BANK_ERROR_PERCENT`, `BANK_ERROR_MERCHANT`, the processing delay and `BANK_SLOW_PERCENT` also apply to a void: a 500 before the cancellation cancels nothing, and neither does a request whose client disconnected, while a delayed response arrives when the cancellation has already been recorded. The bank takes the merchant of the cancellation from the stored authorization request. Repeating a void is safe: the cancellation is idempotent.

**A simplification: a void after the capture is not modeled.** At a real bank only an authorization whose money has not been captured yet can be canceled; after a capture a refund is needed. The emulator has no capture: captured is a status only in Payments.Api.

**Decisions are kept in memory.** After a restart the emulator forgets them, and cancellations as well: an authorization that arrives after a restart may be approved even if the payment was canceled before it. A real bank must store the cancellation durably, see [limitations](../../docs/limitations.md).

**A failure for one merchant** (`BANK_ERROR_MERCHANT`). The bank answers 500 to every authorization and cancellation of this merchant and serves the others as usual. For the client this is the same error before the decision, except that a retry will not help until the failure is over. It is used to check that failures of one merchant do not open the Payments.Api circuit breaker for everyone (stage 3, step 6).

**A deterministic decline for tests** (`BANK_DECLINE_MERCHANTS`). The bank always declines authorizations of merchants in the range, regardless of `BANK_DECLINE_PERCENT`. There is nothing to cancel in such an authorization: a void gets a 409, like any declined payment. In k3d the range `9800000000-9899999999` is reserved for the smoke test: every run takes a new merchant from it so that the subscription API issues a new secret. The other merchants are served with the usual random share of declines.

## Settings

Environment variables; an invalid value is an error at startup.

| Variable | Default | What it does |
|---|---|---|
| `BANK_ADDR` | `:5300` | address and port |
| `BANK_LATENCY_MS` | 50 | payment processing time |
| `BANK_JITTER_MS` | 20 | a random part of up to this many milliseconds is added to it |
| `BANK_DECLINE_PERCENT` | 2 | share of declined payments |
| `BANK_ERROR_PERCENT` | 0 | share of 500 responses before the decision or the cancellation |
| `BANK_SLOW_PERCENT` | 0 | share of late answers, for both an authorization and a cancellation |
| `BANK_SLOW_MS` | 5000 | how long a late answer is delayed |
| `BANK_ERROR_MERCHANT` | 0 | the merchant whose every authorization and cancellation gets a 500; 0 means there is none |
| `BANK_DECLINE_MERCHANTS` | empty | the merchant range `FROM-TO` (inclusive) that the bank always declines; empty means there is none. A setting for the smoke test: it gives a deterministic `declined` on a new merchant for its own subscription |

## Running

```powershell
cd src\bank-emulator
go run .
```

In a second window:

```powershell
$body = '{"paymentId":"0192f0c8-0000-7000-8000-000000000001","merchantId":42,"amount":150000,"currency":"RUB"}'
Invoke-RestMethod -Method Post -Uri http://localhost:5300/v1/authorizations -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:5300/v1/authorizations/0192f0c8-0000-7000-8000-000000000001
```

An unreliable bank: 10% failures and 5% late answers.

```powershell
$env:BANK_ERROR_PERCENT = "10"
$env:BANK_SLOW_PERCENT = "5"
go run .
```

Ctrl+C stops the server gracefully: it stops accepting connections and waits for the requests in progress.

## Tests

```powershell
go test ./...
go vet ./...
```

- `bank_test.go`: the bank's logic: approval and decline, a repeated request, a conflict, `Get`, one decision for concurrent requests, probabilities and delay; for a cancellation, four outcomes including an unknown payment, a late authorization after it, a final decline, `Get` and a repeated authorization after it, one cancellation for concurrent requests. Randomness is replaced with a fixed value in the tests.
- `handlers_test.go`: HTTP through `httptest`: response codes and validation, and above all the three kinds of failure and a failure for one merchant. The tests check that there is no decision after an error or after a client that left, and that with a late answer the decision is already visible through `GET` while the answer itself has not arrived yet. The same checks for a cancellation, plus 200 and 409.
- `config_test.go`: default values, reading environment variables, rejecting invalid values.

`go test -race ./...` additionally looks for data races; on Windows it needs a C compiler (gcc).
