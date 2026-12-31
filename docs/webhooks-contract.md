# Webhook contract

**English** | [Русский](webhooks-contract.ru.md)

**Status: draft of task 1 of stage 6.** The plan is [stage-6.md](stage-6.md). This document describes what a merchant receives and what it must do. Everything written here is checked by tests: the signature by a golden file, the rest by the tests of `webhook-sink` and the deliverer (tasks 3, 6, 7).

## What arrives and when

When a payment gets a final status, the merchant's address receives an event about it in a `POST` request. If there is no successful response, the request is repeated, so the same event may arrive more than once. There are three types:

| Type | When | Source of the event |
|---|---|---|
| `payment.captured` | the payment is captured | `PaymentCaptured`, topic `payments.captured` |
| `payment.declined` | the payment is declined | `PaymentFinalized`, topic `payments.finalized` |
| `payment.voided` | the payment is voided | `PaymentFinalized`, topic `payments.finalized` |

A payment has exactly one final event. All attempts to deliver it carry the same `Webhook-Id`. A subscription does not receive events from before it was created.

## Receiver address

The address (the receiver URL) is set through the subscription API (`PUT /merchants/{id}/webhook`). Requirements:

- **`https://` only**, with verification of the receiver's certificate. The API rejects an address with `http://` with a `400`. The exception is an exact address from the service's list of trusted exceptions (`WEBHOOK_DELIVERY_URLS`); it exists only for the test environment (the `webhook-sink` emulator), and a merchant must not rely on it.
- An address without a user name and password, without a fragment (`#...`) and without control characters. For a public HTTPS receiver only port `443` is allowed: it can be omitted or written explicitly as `:443`. An exact trusted exception in `WEBHOOK_DELIVERY_URLS`, set by the administrator for the test environment, may use another valid port.
- **The address must lead to a public IP.** Local, internal and service ranges are forbidden (`localhost`, private networks, link-local, cloud metadata addresses and the like). If the name resolves to several addresses, all of them must be public.
- The check is made twice: when a subscription is created or changed, and on every connection before sending, by then against the IP the service is connecting to. So an address that passed the check but later started pointing into an internal network (a DNS change) will not get the delivery.
- When a subscription is created, an invalid or forbidden address returns a `400` with the JSON `{"error":"invalid receiver URL"}`. If the name is not found in DNS or has no addresses, the API also returns a `400`, but with a hint: `{"error":"receiver host name not found; if its DNS record was just created, retry later"}` (most often this is a typo, but a record created a moment ago may not have propagated yet). If the name could not be resolved because of a timeout or a temporary DNS failure, the API returns a `503` with `{"error":"receiver DNS resolution failed; retry later"}`: `5xx` is kept for what the client cannot fix. The address and DNS details are not disclosed in the response, and the log shows only the category (`dns_not_found`, `dns`, `timeout`, `blocked_address`, `invalid_address`). The client should limit the number of retries.
- Redirects are not followed (see below).

Tokens in the address are acceptable, but the service does not show the address in logs and metrics; do not publish it yourself either.

## Request

A `POST` to the merchant's address, `Content-Type: application/json`, a UTF-8 body, camelCase keys:

```json
{
  "eventId": "evt_0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42",
  "type": "payment.captured",
  "createdAt": "2026-12-13T10:15:30.123456Z",
  "data": {
    "paymentId": "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42",
    "merchantId": 42,
    "amount": 150000,
    "currency": "RUB",
    "status": "captured",
    "paymentCreatedAt": "2026-12-13T10:15:29.987654Z"
  }
}
```

- `eventId` is the event identifier, `evt_` plus the payment identifier. It is computed from the payment, so a payment always has the same one, even if the delivery is ever restored from the database again.
- `createdAt` is the moment the payment got its final status (by the clock of the Payments.Api database). It is not the sending time.
- `data.amount` is in the minor units of the currency (kopecks), an integer. `data.currency` is only `RUB` so far.
- `data.status` is `captured`, `declined` or `voided` and matches the type.
- `data.paymentCreatedAt` is when the payment was created.
- Times are RFC 3339, UTC, with microseconds.
- The platform fee (`fee`) is **not part** of the event: it is an internal calculation of the platform. A field can be added later without breaking receivers, but it cannot be removed. A receiver must ignore fields it does not know.

The body is stored once, when the event is received, and is sent **byte for byte** on every attempt. Verify the signature against the raw request body. Parsing and reserializing the JSON can change the bytes: the key order and the whitespace.

### Headers

| Header | Value |
|---|---|
| `Webhook-Id` | the same as `eventId`; identical for all retries |
| `Webhook-Timestamp` | the time of this attempt: an integer number of Unix seconds in base 10; new for every attempt |
| `Webhook-Signature` | the signature, format below |
| `User-Agent` | `highload-webhooks/1` |

## Signature

The format follows [Standard Webhooks](https://www.standardwebhooks.com/).

1. The signed text: `Webhook-Id`, a dot, `Webhook-Timestamp`, a dot, the body. The timestamp is taken exactly as it is written in the header.
2. HMAC-SHA256 of this text. The key is the UTF-8 bytes of the entire secret, including the `whsec_` prefix. Do not decode it from Base64.
3. The result is encoded in base64 (the standard alphabet, with `=`).
4. The header value is `v1,` followed by the result. The header may contain several signatures separated by a space (this will be useful when the secret is changed): one match is enough for the receiver. Signatures with an unknown version are skipped.

The secret is `whsec_` plus 32 random bytes in base64. The service generates it and shows it to the merchant once, when the subscription is created.

The receiver must:

1. Take the raw body and the three headers.
2. Reject the request if the timestamp differs from its own clock by more than 5 minutes in either direction. Otherwise an intercepted request could be replayed later.
3. Recompute the signature and compare it **in constant time** (`hmac.Equal`, `hmac.compare_digest`, `CryptographicOperations.FixedTimeEquals`). An ordinary string comparison stops at the first difference, and the response time lets an attacker guess the signature byte by byte.
4. Drop duplicates by `Webhook-Id`: delivery is at-least-once, and the same webhook may arrive more than once.

### Why `Webhook-Id` is part of the signature

The stage plan signed the string "timestamp, dot, body". The identifier was added, as in Standard Webhooks: otherwise someone holding one genuine request could change the `Webhook-Id` header and get around the receiver's duplicate rejection. The cost is one extra concatenation.

### Golden file

[`src/webhook-service/testdata/signature-golden.json`](../src/webhook-service/testdata/signature-golden.json) contains a known secret, identifier, timestamp, body and signature. It is checked by two independent pieces of code:

- Go: `go test ./...` in `src/webhook-service` (the `internal/signature` package);
- Python: `python docs/examples/verify_webhook.py` (a [receiver example](examples/verify_webhook.py), standard library only).

If one of them changes the algorithm, the other fails. The secret in the file is for tests only and is not used anywhere else.

## Receiver response

| Response | What the service does |
|---|---|
| `2xx` | delivered; at most 4 KiB of the response body is read and discarded |
| `410 Gone` | the receiver has disabled the subscription: the delivery becomes `dead` and the subscription is turned off; the merchant's other `pending` and `in_flight` deliveries move to `dead` with the reason `subscription_disabled`. The exception is a stale `410`: if the subscription address was changed while a request to the previous address was in flight, the response belongs to the old receiver. The subscription stays enabled, and the delivery returns to the queue at once (without a pause) and goes to the new address; this attempt also counts towards the total |
| the address failed the check at sending time (a forbidden range, including after a DNS change; an invalid format, or `http://` outside the exceptions) | the request is not sent; the delivery becomes `dead` at once without retries, and `last_error` is `blocked_address` or `invalid_address`. The subscription **stays enabled**: the merchant's next events will each get one such failure too, until the address is fixed through the API. Address errors do not count towards the breaker. A stale delivery to the previous address (if the address was changed in the meantime) is retried to the new one, as with a `410`. After the address is fixed, it can be returned to the queue with the `replay` command |
| `429`, `503` with `Retry-After` | the service honors `Retry-After` up to the configured cap (1 hour by default); if the scheduled pause is longer, it waits for the scheduled pause (rule below) |
| any other response: other `4xx` (including `401`, `403`, `404`), `5xx`, `3xx`, a timeout, a dropped connection, a refused connection, a temporary DNS error | a retry on schedule |

- Redirects are not followed: a `3xx` is a failure with a retry on schedule.
- In the current test environment the total request timeout is 5 seconds and the connection timeout is 2 seconds. It is better to process the event after responding.
- `401`, `403` and `404` are retried too: the merchant may fix the settings within the retry window.

## Retries

The first attempt is made right after the event is received. After each failure we wait according to the schedule. This is the default one:

| After failure no. | 1 | 2 | 3 | 4 | 5 | 6 | 7 |
|---|---|---|---|---|---|---|---|
| Pause | 1 s | 5 s | 30 s | 2 min | 10 min | 1 h | 6 h |

- By default there are 8 attempts in total: one more than the pauses in the schedule. The pauses between them add up to about 7 hours 13 minutes; this is the nominal length of the schedule, not a deadline. The actual time also depends on the jitter, on `Retry-After`, on the duration of the requests and on breaker pauses. Each pause is randomly changed by ±20% (jitter) so that the retries of many deliveries do not all arrive at once.
- `Retry-After` (seconds or an HTTP date) is taken into account for `429` and `503` and is capped, at 1 hour by default. The service waits for the longer of the two: this capped delay or the scheduled pause with its jitter. So the later pauses may still be longer than an hour. The schedule, the jitter and the cap are in the settings and are checked at startup.
- After the last failure (the eighth by default) the delivery gets the status `dead` and goes to the DLQ. The API lists the 100 most recent `dead` deliveries of a merchant. The delivery can be returned to the queue with the `replay` command if the subscription is enabled; otherwise the API returns a 409. The `Webhook-Id` stays the same, the timestamp and signature are new, and the attempt counter starts again. The receiver will see it as an ordinary retry.
- After a series of failures the address is paused (the breaker): by default 3 failures in a row pause it for 1 minute. Its deliveries are postponed; this does not use up attempts, but the event arrives later. After the pause requests resume, and until the first success every new failure pauses the address again.
  - **Counted as a failure:** `429` (with or without `Retry-After`), `4xx` except `410`, `5xx`, `3xx` and any other code that is not `2xx`, a timeout, a dropped or refused connection, a DNS error.
  - **Not counted:** `410` and address errors (`blocked_address`, `invalid_address`).
  - **Any `2xx` resets the series.**
  - The series is counted per URL, not per merchant: merchants with the same URL share it. `Retry-After` postpones only the delivery that received it; the rest of the queue to the address is held back only by this pause.

## Guarantees

- **Delivery attempts and duplicates.** For a valid event with the subscription enabled, the service writes the delivery before the Kafka commit and retries sending on errors. As long as the PostgreSQL data is intact and an event not yet read is still available in Kafka, this makes it possible to resume processing after a failure. A duplicate with the same `Webhook-Id` is possible: the request may have arrived while the response was lost. Exactly-once and successful receipt are not guaranteed; after the attempts are exhausted the record moves to `dead`. A failure in the cluster exactly between the write and the Kafka commit has not been tested; a local integration test checks reprocessing.
- **Ordering is not guaranteed.** Between payments there is no order at all. One payment has one event.
- **A limited number of attempts.** If the final attempt fails, the delivery becomes `dead` but is not lost: it stays in PostgreSQL. Even if it is no longer among the most recent ones listed by the API, it can be returned to the queue with `replay` by its ID (the same as `Webhook-Id`) while the subscription is enabled.
- **The limit of the source.** If an unread event has been deleted from Kafka by retention time or size, no delivery is created for it; in the k3d cluster the retention is 1 hour. Events that arrive while the subscription is missing or disabled are not restored when it is enabled later. Invalid events are skipped and counted in a metric. Additional limitations and open checks are in [stage-6.md](stage-6.md).
- **Disabling a subscription.** A request already sent at that moment may still reach the receiver; its lease is canceled, and a stale response does not change the `dead` status. So a replay after the subscription is enabled again may deliver a duplicate.

## Open questions

- Whether a header with the attempt number (`Webhook-Attempt`) is needed: it is not required for the receiver, and `webhook-sink` can count attempts itself.
