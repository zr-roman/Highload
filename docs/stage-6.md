# Stage 6: webhooks for merchants

**English** | [Русский](stage-6.ru.md)

**Status: complete for the learning environment; load criteria not confirmed.** [All stages](../README.md#stages).

Goal: when a payment gets a final status (`captured`, `declined` or `voided`), the merchant receives an HTTP request at its address. Delivery is at least once, the request is signed, failures are retried with a growing pause, and whatever could not be delivered within the whole retry window goes to the DLQ, from where it can be returned to the queue. A slow or dead receiver disturbs neither other merchants nor payment intake. The service is written in Go and reads the events of stage 5.

## What already exists

- The `PaymentFinalized` event in the `payments.finalized` topic for `declined` and `voided`, and the `PaymentCaptured` event in `payments.captured` for captured payments ([Contracts](../src/Contracts)). The comment on `PaymentFinalized` names stage 6 directly: webhooks read both topics, because captured payments do not go to `payments.finalized` ([measurement](load-testing.md#stage-5-the-cost-of-the-final-status-event)).
- A sample consumer: `HistoryConsumer` commits offsets only after the batch has been written to MongoDB.
- A sample Go service: the [bank emulator](../src/bank-emulator), with settings checked at startup, `{"error": "..."}`, a Dockerfile and tests.
- Rollout: Backend CI builds the images, scans them with Trivy, signs them and attaches an SBOM; Argo CD picks up the manifests ([gitops.md](gitops.md), [security.md](security.md)).

There is no separate merchant entity: `merchantId` is a number in the payment; the webhook address and secret are stored in the service's subscription.

## Design decisions

**Decided on 13 December 2026:** the recommendations for decisions 1–5 were accepted (rows in [decisions.md](decisions.md) with "Stage = 6"). For decision 5, the platform fee (`fee`) is not part of the event. Decision 6 was postponed until task 9; the service now exposes its own metrics.

The options and recommendations as of the time of the choice are kept below. The decisions made are recorded in [decisions.md](decisions.md) with "Stage = 6" in the column.

**Decision 1. The Kafka client for Go.** The "standard library only in Go" rule cannot be followed here: the library has no Kafka client. `confluent-kafka-go` requires cgo, and there is no `gcc` on the laptop. The options are `franz-go` (pure Go, a full set of features for consumer groups and manual commits) or `segmentio/kafka-go` (a simpler API, less control). `franz-go` was chosen because a manual commit after the database write is needed, and the defaults are verified by experiment in any case (task 5). The `pgx` driver was also added for PostgreSQL; the other exceptions are described in `decisions.md`.

**Decision 2. Where the queue of deliveries and retries lives.**
- (a) PostgreSQL, a separate `webhooks` database: a deliveries table with `next_attempt_at`, a `FOR UPDATE SKIP LOCKED` select, and the DLQ as the `dead` status. It survives everything Postgres survives; a retry a day later is just a row.
- (b) Retry topics in Kafka (`webhooks.retry.1m`, `.10m`, `webhooks.dlq`). No new database, but the cluster keeps topics for 1 hour and 64 MB per partition, while the retry window is hours. To make this work, the retention in the cluster would have to change.
- (c) Redis, a sorted set by time. Fast, but a queue that must not be lost would end up in a store with different guarantees.

Recommendation: (a). This is the same technique as with the outbox and the payment recovery queue, and the Kafka retention (1 hour) is by definition shorter than the retry window.

**Decision 3. Where a merchant's address and secret come from.** The options: (a) a subscriptions table in the `webhooks` database and a small API (`PUT/GET/DELETE /merchants/{id}/webhook`); (b) a configuration file. Recommendation: (a), but minimal: one address per merchant, and the service generates the secret and shows it once. Secret rotation, several addresses and filters by event type go to the backlog. The API has no authentication, like the other services in the cluster; this is a deliberate simplification of a test environment.

**Decision 4. Guarantee and ordering.** At-least-once: the receiver must drop duplicates by the `Webhook-Id` header (the event identifier, the same for all retries). We do not promise exactly-once, because it is impossible to confirm that the receiver processed a request whose response we never got. We do not guarantee ordering between payments: a payment has exactly one final event, as in the history.

**Decision 5. The event contents and address protection.** The types: `payment.captured`, `payment.declined`, `payment.voided`. Whether to include `fee` in `captured`: it is in `PaymentCaptured` and is useful to the merchant, but it is an internal calculation; to be decided. SSRF protection is mandatory, otherwise a merchant would make the service access internal addresses that are not theirs: loopback, private and link-local addresses are forbidden, with the check made at connection time (against DNS rebinding), redirects are forbidden, and the response size is limited. In the test cluster the receiver is an emulator, that is, a private address, so an explicit list of allowed addresses is needed there.

**Decision 6. Metrics of the Go service.** The service's own `/metrics` in the Prometheus text format was chosen; collection, alerts and limitations are described in [observability.md](observability.md#webhooks).

## How it will work

```mermaid
flowchart LR
    K1{{"payments.captured"}} --> W["webhook-service (Go)"]
    K2{{"payments.finalized"}} --> W
    W -->|"inbox: a delivery per event with an enabled subscription"| DB[("webhooks DB")]
    DB -->|"leases one delivery, SKIP LOCKED"| D["deliverer: workers, per-address limit"]
    D -->|"POST + signature"| M["merchant's server or webhook-sink"]
    D -->|"result, next attempt"| DB
    DB -.->|"attempts exhausted: dead"| Q["DLQ: view and replay through the API"]
```

There are no external HTTP or Kafka calls inside a transaction. A deliverer worker selects one row and gives it a lease (`lease_until`), then makes the HTTP call outside a transaction and saves the result. If the service crashed halfway, rows with an expired lease become available again, in the same way as the recovery of stuck payments at stage 2.

The main architectural danger is that a slow receiver blocks the queue: one merchant whose server takes 10 seconds to answer can occupy all the workers. To limit the effect, there is a limit on parallel requests per address, a select that is not skewed towards one merchant, and a breaker per address; one and two replicas were compared under synthetic load ([results](webhook-lock-profile-results.md)), while the effect on end-to-end payment throughput is still to be confirmed.

## Tasks

Detailed results of the drills in the cluster and the reconciliation commands are in the [stage 6 reports](stage-6-exercises.md); the load results are in [load-testing.md](load-testing.md#webhooks-preliminary-load-checks-15-december-2026).

**Partial, accepted as sufficient for the learning project:** the functional checks were considered sufficient for the test environment, but some of the original checks or criteria remain open. They are listed in the task descriptions and, where separate work is needed, in the [backlog](backlog.md#webhooks-open-checks-of-stage-6). The status does not mean that the unconfirmed criteria are met.

| No. | Task | Status | Size | After |
|---|---|---|---|---|
| 1 | Webhook contract and signature | done | S | decisions 4, 5 |
| 2 | Go service skeleton | done | S | decision 1 |
| 3 | `webhook-sink` receiver emulator | done | M | 1 |
| 4 | Schema of the `webhooks` database | done | S | decision 2 |
| 5 | Receiving events from Kafka | partial, functional scope accepted | M | 2, 4 |
| 6 | Deliverer: lease, workers, per-address limit | partial, functional scope accepted | L | 3, 5 |
| 7 | Retries, DLQ, breaker | partial, functional scope accepted | L | 6 |
| 8 | Subscriptions, API and address protection | done, test environment only | M | 4, decision 3 |
| 9 | Observability | partial, learning scope accepted | M | 6, 7 |
| 10 | Kubernetes and CI | done; limitations below | M | 8 |
| 11 | End-to-end tests and smoke test | done; limitations below | M | 10 |
| 12 | Chaos and load | functional drills done; load criterion open | L | 9, 11 |
| 13 | Closing the stage: documents | done | S | 12 |

### Task 1. Webhook contract and signature

**Status:** done. The contract and the golden file of the signature, checked by both Go and Python, are in [webhooks-contract.md](webhooks-contract.md).

**Open checks and limitations:** none within this task; the implementation of delivery is checked in tasks 5–8.

### Task 2. Service skeleton

**Status:** done. The Go service, its settings, graceful shutdown, image and health checks are described in the [service's README](../src/webhook-service/README.md).

**Open checks and limitations:** none within this task.

### Task 3. The `webhook-sink` receiver emulator

**Status:** done. The [receiver](../src/webhook-service/cmd/webhook-sink/README.md) checks the signature and provides failure and delay modes.

**Open checks and limitations:** none within this task; the sink keeps its data in memory and loses it on a restart.

### Task 4. Schema of the `webhooks` database

**Status:** done. The database, tables, migrations and indexes are checked on a dedicated PostgreSQL instance; the settings are in the [service's README](../src/webhook-service/README.md).

**Open checks and limitations:** none within this task.

### Task 5. Receiving events from Kafka

**Status:** partially done. Both topics are read, with the delivery written before the offset is committed; a redelivery and a database error are checked by automated tests. On k3d, processing of an event after the consumer was stopped was checked ([report](stage-6-exercises.md#task-5-processing-after-the-consumer-was-stopped)). Events processed while the subscription was disabled or missing are not restored once it is enabled.

**Open checks and limitations:** in the cluster, check a sudden failure exactly between the write to PostgreSQL and the Kafka commit, and make sure that rereading the event does not create a second delivery. A forced deletion of the pod under load has been checked, but that failure moment is not confirmed.

### Task 6. Deliverer

**Status:** partially done. Workers, the lease, the signature and the per-URL limit are implemented; the test `Test_A_Hanging_Receiver_Does_Not_Delay_Deliveries_To_The_Others` checks a hanging receiver. A functional [drill](stage-6-exercises.md#task-6-a-hanging-receiver-and-the-delivery-query-plan) and preliminary load measurements were carried out.

**Open checks and limitations:** obtain a comparable load measurement of the effect of a slow receiver on the others. The study of the global lock and several replicas was moved to a separate [backlog](backlog.md#14-the-webhook-queue-lock-and-a-hot-receiver) task. External delivery of `captured` was checked in task 8.

### Task 7. Retries, DLQ, breaker

**Status:** partially done. Retries, `Retry-After`, the DLQ, replay and the breaker are implemented and covered by tests; a receiver failure and replay were checked [on k3d](stage-6-exercises.md#task-7-retries-dlq-and-breaker). Receiver isolation is checked by `Test_Open_Breaker_Of_One_Receiver_Leaves_The_Others_Delivering`.

**Open checks and limitations:** the drill in the cluster used shortened intervals; the full schedule is checked by tests, not by waiting for the whole window in the cluster.

### Task 8. Subscriptions, API and address protection

**Status:** done. The API, the address check and delivery to the sink were checked [on k3d](stage-6-exercises.md#task-8-subscription-through-the-api-and-delivery-to-the-sink). The test `Test_Subscription_Secret_And_Signature_Are_Not_Logged` checks the secret and the signature in specific failure scenarios; a repeated GET does not return the secret. Public receivers must use HTTPS; exact exceptions are set by the administrator.

**Checked:** four signed `captured` events were delivered to external HTTPS receivers: the first on the second attempt, and the three of the repeated series, each through a separate tunnel, on the first ([report](stage-6-exercises.md#external-https-receiver)). The earlier 400 response did not happen again; its cause is unknown, and safe diagnostics are deployed. External delivery of the other outcomes was not checked separately.

### Task 9. Observability

**Status:** partially done. Metrics, a dashboard and alerts were added; collection, queue build-up and firing of the overdue alert were checked [in the cluster](observability.md#webhooks).

**Open checks and limitations:** recheck the other rules and the dashboard when they change; local tests do not confirm the current metric collection in the cluster.

### Task 10. Kubernetes and CI

**Status:** done. The service and the sink are deployed; the tests and image builds are connected to Backend CI. A separate readiness probe was added for the service.

**Checked:** in an isolated instance with Kafka unavailable, `/healthz` returned 200 and `/readyz` returned 503; the signature was verified for the specific digest from the [report](stage-6-exercises.md). Dynamic recovery of readiness and a full check of the network policies are not confirmed separately; the signatures of future images must be verified separately.

### Task 11. End-to-end tests and smoke test

**Status:** done. A Go test checks the three event types after they are published to Kafka. The updated full smoke test on k3d passed: `captured`, `declined` and `voided`, the signatures on the internal sink, the bank's decision and the Ledger check; the cluster was restored. [Result and limitations](stage-6-exercises.md#task-11-smoke-and-final-statuses).

**Left outside the learning scope:** separately confirm a run of the Go test with Kafka and PostgreSQL in the cluster. External delivery of `captured` was checked in task 8.

### Task 12. Chaos and load

**Status:** partially done. [Functional drills](stage-6-exercises.md#task-12-failure-drills-and-preliminary-load) and preliminary load series were carried out; they do not confirm the target load criterion. No actual duplicates were observed in the drills, and the failure of one broker did not mean total unavailability of Kafka.

**Open checks and limitations:** separately check total unavailability of Kafka and the case when a duplicate with the same `Webhook-Id` actually reaches the receiver. Run the agreed load profile, including a hot receiver and a comparison of payment intake before and after the service is enabled. Record the median p99 and the shares of 202/429 against the stage 3 threshold, the commands, the conditions and the limitations.

### Task 13. Closing the stage

**Status:** done. The results and limitations are summarized below; the decision is recorded in [decisions.md](decisions.md), and further checks are in [backlog.md](backlog.md).

## Order of work

The learning scope is complete. The open checks of tasks 5–12 remain separate tasks and are not considered done because of the stage status.

### Reconciliation of the remaining criteria

| Task | Confirmation | What remains open |
|---|---|---|
| 5 | `TestKafkaPostgresRedelivery`, stopping the consumer on k3d, and a crash of a test process after `inbox.Store` in isolated Kafka and PostgreSQL on k3d | The rerun confirmed the same offset and a single `Webhook-Id`; a crash of the running `webhook-service` itself and of its batch loop at this point was not observed. |
| 6 | The hanging receiver test, `EXPLAIN ANALYZE` and a short measurement on a backlog of 100,000 deliveries | The p99 of the sampled lock wait exceeded the preliminary 50 ms; a full profile and the cost of the lock between Pods are not confirmed. |
| 7 | `TestRetryScheduleAndRetryAfter`, the breaker test and the DLQ/replay check on k3d | The drill in the cluster used shortened intervals; the full window was not waited out in the cluster. |
| 8 | The API and address protection; four external HTTPS deliveries of `captured` | The cause of the earlier 400 is unknown; external delivery of the other outcomes was not checked separately. |
| 9 | `alerts.test.yaml`, metric collection and the drill with an overdue delivery | Check the remaining rules and the dashboard against the criteria; do not treat local tests as a check of the current collection in the cluster. |
| 10 | The rollout, the signature of the digest given in the report, and a `/readyz` 503 with Kafka unavailable in an isolated instance | Dynamic recovery and a full check of the network policies are not confirmed separately; future images are verified separately. |
| 11 | The full smoke test on the internal sink and four external deliveries of `captured` | A separate Go test in the cluster and external delivery of the other outcomes are not confirmed. |
| 12 | Small series and drills: an unavailable sink, forced deletion of a pod and of one broker | The target load criteria, total unavailability of Kafka and an actually received duplicate are not confirmed. |

**Decision:** the functional checks are accepted as sufficient to complete the stage in the test environment. The unconfirmed load and failure checks were moved to the [backlog](backlog.md#webhooks-open-checks-of-stage-6); moving them does not mean that the original criteria are met.

## Original definition of done for the stage

These are the original goals, not a claim that they are fully met; the actual scope and the open checks are given in the reconciliation above.

- A payment with any final status is delivered to the receiver with a valid signature; if the service or the receiver goes down, the delivery is not lost and does not stay without retries for longer than the schedule window.
- One slow or dead receiver does not change the delivery time for other merchants (measured before and after).
- Enabling the service does not degrade payment intake beyond the stage 3 threshold (measured before and after).
- `dead` is visible through the API and returns to the queue with the replay command.
- A merchant's address cannot be pointed at internal cluster addresses (tests).
- The image passes CI and is signed, the pod complies with Pod Security restricted, and the network policies let through only what is needed.
- There is a dashboard, and alerts on the queue age, the growth of `dead` and the group lag.

## Risks

- **Kafka retention in the cluster is 1 hour.** If the service is down for longer, events will be deleted unread, and their webhooks will never be sent. Mitigation: an alert on the group lag; the next step is restoring deliveries from PostgreSQL on the model of the history's `--backfill` (in the backlog, not in the stage).
- **The laptop's processor.** One more consumer of two topics, plus outgoing requests. The matrix measurements may not fit; see task 12.
- **A slow receiver blocking the queue.** The main technical risk; it is covered by the per-address limit and the breaker (tasks 6–7) and checked by a measurement: a synthetic one with one and two replicas is done ([results](webhook-lock-profile-results.md)), the effect on the payment flow is not measured yet.
- **The Kafka client in Go.** A new dependency, new defaults. They are verified by experiment (task 5), not from the documentation.
- **SSRF.** Covered in task 8; without it, a service in the cluster becomes a means of reaching internal addresses.
- **Duplicates at the receiver.** This is a property of at-least-once: the contract requires idempotent processing by `Webhook-Id`, and `webhook-sink` counts duplicates so that they are visible.

## Not included in the stage

Several addresses per merchant, a filter by event type, secret rotation, a subscription management UI in the frontend, API authentication, mTLS to the receiver, re-issuing past events. All of this is recorded in [backlog.md](backlog.md) when the stage is closed.
