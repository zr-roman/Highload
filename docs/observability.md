# Observability: Prometheus, Grafana and node failures

**English** | [Русский](observability.ru.md)

The cluster's metrics are collected in Prometheus and shown on Grafana dashboards, which are kept in git next to the manifests. They were used to test node failures: with a Payments.Api replica and with Kafka. Half of the findings turned out to be not about the service but about the monitoring itself; they are in the section ["What the monitoring taught us"](#what-the-monitoring-taught-us). The cluster and the rollout are described in [deploy/k8s/README.md](../deploy/k8s/README.md) and [gitops.md](gitops.md).

## Webhooks

Webhook-service serves `/metrics` on a separate port `5701`, which is available to Prometheus from the `monitoring` namespace but does not open the administrative API on port `5700`. The PodMonitor uses `job="webhook-service"`. The metrics of HTTP attempts `webhook_delivery_attempts_total{result=~"success|error"}` and the histogram `webhook_delivery_duration_seconds` live in the process and are reset on a restart; success means HTTP 2xx, not a confirmation that the result was written to the database. Errors in saving the result are counted separately in `webhook_delivery_result_write_errors_total`.

`webhook_inbox_invalid_events_total` counts attempts to process malformed Kafka events, which the consumer skips. If an offset commit fails, one message may increase the counter again. The event body and its fields are not written to the log; the topic, partition and offset are available for a search. The counter is reset with the process, and there is no separate table for rejected events.

`WebhookEventsSkipped` fires on the first skipped event and clears by itself 15 minutes after the last one. Find the event by the partition and the offset from the log while Kafka still keeps it (1 hour in the cluster), fix the cause, and send the correct event to the same topic: the Ledger, the history and the webhooks skip or overwrite what they already have. A webhook is created only if the merchant's subscription is enabled at that moment.

The queue is read from PostgreSQL on every scrape: `webhook_queue_deliveries{status=~"pending|in_flight|dead|disabled"}` and `webhook_queue_oldest_overdue_seconds`. The overdue time is counted from `next_attempt_at` for `pending` and from `lease_until` for `in_flight` with an expired lease; future retries and leases that are still valid do not increase it. Only enabled subscriptions are counted; if nothing is overdue, the value is zero. `pending` and `in_flight` refer to enabled subscriptions, `disabled` means unfinished deliveries of disabled subscriptions, and `dead` means all deliveries in the DLQ. With several replicas each queue value reflects one shared database, so `max` is used, not a sum. On a PostgreSQL error the queue metrics are not replaced with zeros: `webhook_queue_scrape_success` is 0, and a separate alert appears.

The metric `webhook_queue_oldest_overdue_seconds` replaces the former `webhook_queue_oldest_pending_seconds`: its meaning has changed, so the old name is no longer exported. During a rollout, if the rules have already been updated and the old image is still running, `WebhookQueueMetricsUnavailable` warns that the new metric is missing; the warning should disappear after the image is updated. External dashboards and queries with the old name have to be updated.

The dashboard **Highload · Вебхуки** (Webhooks) shows the queue, attempts, duration and Kafka lag. Preliminary alerts: a job overdue by more than 5 minutes for 2 minutes, growth of the DLQ over 10 minutes, a lag of the `webhooks` group above 1000 messages for 2 minutes, and unavailable monitoring. The threshold has to be refined from the results of a drill. A separate `WebhookKafkaOffsetsIncomplete` warns when the number of partitions with an offset in either topic is not eight: some are missing, or the topic has grown (a new partition counts from its first committed offset). A new group may not have committed some offsets yet, and a missing one should not be treated as a zero lag. The common `KafkaExporterUnavailable` also applies to the webhook metrics.

After a rollout, check the collection with the queries `up{job="webhook-service"}`, `webhook_queue_scrape_success{job="webhook-service"}` and `kafka_consumergroup_lag{job="kafka-exporter",consumergroup="webhooks"}`.

**The drill of 15 December 2026.** With the sink stopped, payment `01a27682-36ae-7eca-9c29-f700ec5afbf1` of merchant `1042200115` ended as `captured`. In Prometheus the number of `pending` grew from 0 to 1, the former metric of the age since creation reached about 58 seconds, and the counter of HTTP errors reached 3. After the sink was restored, the queue and its age returned to zero and the counter of successful attempts grew to 1; in PostgreSQL the delivery got the status `delivered` after four attempts, with a 204 response. The drill used the former metric and does not check the new overdue metric. The service and Argo CD were restored.

**The check of `WebhookQueueOld` on k3d, 15 December 2026.** A subscription was created through the API for a separate merchant `1937426809`; the receiver `webhook-sink` was stopped, and its breaker was temporarily opened by hand so that a delivery ready to be sent would stay in the queue. Payment `01a27a81-8a40-7e55-86cd-4244e0608226` got `captured`; the delivery waited in `pending` without attempts. The overdue metric grew from zero: observed at 315 s the alert was `pending`, at 435 s it was `firing`. The thresholds of the rule were not changed: overdue by more than 300 s for 2 minutes.

After the sink was restored, the test secret was registered again, because the sink keeps its state in memory; the temporary breaker was removed. The sink accepted the signed event, the delivery moved to `delivered` on the first attempt with a 204 response, the overdue metric returned to zero, and the alert cleared. The test subscription was disabled, the secret deleted, and Argo CD returned to `Synced` / `Healthy`. The breaker opened by hand modeled a long block of a ready delivery; this is neither a check of the ordinary retry schedule nor a load measurement.

The first attempt at the drill was cut short by an error in the scenario's check of one row of a PostgreSQL result. The sink, the breaker and Argo CD were restored; after the test subscription was disabled, delivery `01a27a7e-7083-7f60-8c3e-888846909a3c` of merchant `1820391240` remained in the DLQ with the status `dead` and the reason `subscription_disabled`. It took no part in the successful repeated check.

## How it works

### Check of the antifraud telemetry, 13 December 2026

For later diagnostics the counter `antifraud_redis_errors_total` was added, with bounded labels for the transport, the operation and the type of error; the description and a query example are in the [antifraud README](../src/antifraud-service/README.md#telemetry). The new labels start arriving after the updated antifraud is built and rolled out, and they do not clarify the errors of past runs.

A check of the new image under load showed that for new series of a counter `increase` may return zero although the absolute counter is already above zero: the errors happened before the first recorded point of the series. To diagnose a first appearance, save the absolute values and the export time, without automatically treating them as exact values for the interval. [The result of the runs](load-testing.md#checking-the-redis-error-metrics-under-load-13-december-2026).

In the local Kubernetes cluster the Argo CD application `highload` was `Synced / Healthy`, and both antifraud replicas were ready. The image `ghcr.io/zr-roman/antifraud:2cf7186b8763` was built from a commit that contains the telemetry change `b5a1ddd`. A test payment `01a26f29-a475-79b1-8fbd-4fea4a76622b` of merchant `889945677` for ₽123 was created through the Payments API; the API returned `captured`, and the payment was left in the test environment.

After waiting for the export interval, Prometheus showed the antifraud service's own `antifraud_checks_total`, `antifraud_decisions_total` and the series of the histogram `antifraud_check_duration_milliseconds_{bucket,count,sum}` with separate `instance` values for the two pods; the outcomes `success` and `allow` and the transport `http` are visible. Before the export the first query returned no data: the absence of a series right after a request does not prove an error. The series `antifraud_failures_total` was not observed; no failure was deliberately created during this check, so the absence of the series says nothing about whether the error counter works.

The request was sent with a `traceparent` with the identifier `721c6a77654d4a5392747b176a883b90`, but the trace panel could not be opened during the check: the built-in browser ended with an error. Later the panel was opened and this ID, two IDs of the load run and a new test ID were checked: none was found. During the load run the collector was getting a partial success with dropped spans, and the dashboard was logging `Duplicate span id` errors. An end-to-end trace Payments API → antifraud → Redis on the cluster is not confirmed; the loss of spans needs diagnosing. The results and limitations of the repeated check are in the [report](load-testing.md#repeated-diagnostics-of-redis-and-the-saved-traces); the local passing of traceparent and the Redis spans were checked separately earlier, see the [antifraud README](../src/antifraud-service/README.md#telemetry).

History.Service exports read metrics through its own OpenTelemetry meter `History.Service`. The counter `history.read.requests` counts requests that passed validation, with the outcome `success` or `error`. The histogram `history.read.duration` measures the reading of a page in milliseconds, including MongoDB. The histogram `history.read.page.size` shows the number of payments in a successful page. Requests rejected at validation and requests canceled by the client are not included in these metrics. The total duration of HTTP requests and the responses by code are measured by the standard ASP.NET Core instrumentation.

After the Prometheus conversion the duration histogram is available as `history_read_duration_milliseconds`. For example, p95 and p99 over five minutes can be obtained with the queries `histogram_quantile(0.95, sum by (le) (rate(history_read_duration_milliseconds_bucket{outcome="success"}[5m])))` and `histogram_quantile(0.99, sum by (le) (rate(history_read_duration_milliseconds_bucket{outcome="success"}[5m])))`. These calculations need observations and published histogram buckets.

```
 Payments.Api, Ledger ──OTLP──► OpenTelemetry Collector ──OTLP──► Prometheus ◄── scrape: kubelet, kube-state-metrics,
        (every 15 s)                   │                        (namespace          node-exporter, Traefik, Argo CD
                                       └──► Aspire dashboard     monitoring)
                                            (traces, logs)            │
                                                                      ▼
                                                   Grafana: «Highload · Платежи», «Highload · Устойчивость»
```

- **kube-prometheus-stack** is installed by Argo CD from the Helm chart: [deploy/argocd/monitoring.yaml](../deploy/argocd/monitoring.yaml), with the values in [deploy/monitoring/values.yaml](../deploy/monitoring/values.yaml). The alert rules are in [deploy/k8s/alerts.yaml](../deploy/k8s/alerts.yaml) and are checked by CI (the section ["Saga alerts"](#saga-alerts)); Alertmanager sends fired alerts to Telegram, to the bot `@HighloadAlert192832Bot` (the token is the SealedSecret `deploy/monitoring/secrets/alertmanager-telegram-sealed.yaml`): critical ones are repeated once an hour, warnings once every 4 hours, and "resolved" arrives too. A message has a line with the summary for each alert of its group, and the description once if it is common: Telegram cuts a message at 4096 characters, and an alert by partition may bring 16 at a time. So whatever tells one alert from another has to be in its `summary`. The same alerts are visible in its UI and in Grafana. The chart's default rules are turned off: they are written for kubeadm, and on k3s some of them fire all the time.
- **The service metrics arrive over OTLP**, not through a scrape. The services send them to the Collector ([deploy/k8s/otel-collector.yaml](../deploy/k8s/otel-collector.yaml)), and it sends them to the OTLP receiver of Prometheus and to the Aspire dashboard. How names are converted: dots become `_`, counters get `_total`, the unit is added as a suffix (`ledger.payment.delay`, ms → `ledger_payment_delay_milliseconds`), `service.name` → `job`, `service.instance.id` → `instance`.
- **Traefik, Argo CD, Kafka Exporter and the Redis exporters** are polled by Prometheus itself: the PodMonitors and ServiceMonitors are in [deploy/k8s/monitors.yaml](../deploy/k8s/monitors.yaml). The Strimzi exporter reads the saved offsets of the `ledger`, `webhooks` and `history` groups even without active consumers (`showAllOffsets: true`). Access to the internal Kafka port is set by the Strimzi policies and [network-policies-egress.yaml](../deploy/k8s/network-policies-egress.yaml).
- **The dashboards are JSON in [deploy/k8s/dashboards](../deploy/k8s/dashboards)**; kustomize builds a ConfigMap from them with the label `grafana_dashboard: "1"`, and the Grafana sidecar finds it and puts the files on disk. A change to a dashboard is a commit, like everything else. A dashboard changed in the UI goes back to the version from git at the next synchronization.
- **The monitoring lives on server-0**: Prometheus, kube-state-metrics, Grafana and the Collector are pinned to the control-plane node. Why is explained in the findings.

## Dashboards

**«Highload · Платежи»** (Payments) is the path of a payment:

The section «История платежей — History.Service» (Payment history) shows the delay from the final status to the write in MongoDB, the page read time (p50, p95 and p99), the rate of successful requests and errors, the average page size, the Kafka consumer lag by partition and the write rate by status. In an idle cluster the charts based on `rate` may have no data until the next request or payment. The histogram quantiles are approximate, and the write delay depends on the clock difference between the services. The lag is sent by History.Service itself, so its disappearance when the service stops needs separate monitoring.

| Panel | What question it answers |
|---|---|
| POST /payments by response status | How many were accepted and with what outcome: 201, 202 (the bank did not answer in time), 422, 429 |
| Response time | p50, p95, p99 across all replicas |
| Payment outcomes | Captured, declined, voided (including those voided by recovery because the bank did not know about them), without a bank answer, repeats by idempotency key, limits |
| The Postgres connection pool | How many connections the busiest replica uses against the size of the pool |
| Captured → sent from the outbox → written to the journal | Three rates on one chart. If they diverge, a queue is building up somewhere |
| Age of the oldest message in the outbox | How far sending to Kafka lags behind |
| Ledger lag by partition | How many messages are not in the journal yet; a skew of one partition is visible only this way |
| From capture to the write to the journal | The whole asynchronous path in one number |

The «Сага» (Saga) row on the same dashboard shows what happens between the bank and the capture (the statuses and transitions are in the [README](../README.md#payment-statuses)):

| Panel | What question it answers |
|---|---|
| Antifraud decisions | How many payments the antifraud service allowed, denied and left without a decision, separately in the request and in recovery |
| Fail open | How many were captured without a check, and what share of the checks in the request that is |
| Voided payments by reason | A denial by the antifraud service and a void; the bank did not know about the payment, and recovery voided it (`timeout_reversal`); the bank itself answered that the authorization was voided |
| Left in progress | How many sagas left a payment waiting for the bank or the antifraud service |
| Age of the oldest unfinished payment | How long the oldest payment has been waiting in `created` and in `authorized`; the red line is the alert threshold, 5 minutes |
| Antifraud response time | p50 and p99 of each attempt: a retry is a separate attempt |

**«Highload · Устойчивость»** (Resilience) shows what is happening to the cluster:

| Panel | What question it answers |
|---|---|
| Traefik → Payments.Api: attempts by code | Attempts, not requests: an attempt to a dead pod that was retried on another one is here too |
| Traefik: what the retries hid | Attempts to the pods with 5xx against 5xx responses to the client. The difference is the work of the retries |
| Nodes | Ready according to Kubernetes |
| Available replicas, restarts | Readiness and container crashes |
| HPA | How many replicas there are and how many HPA wants, CPU load against the target, CPU by pod |
| Redis: memory | Data against `maxmemory`, keys dropped per second, container memory against its limit ([Redis memory](redis.md#memory)) |

The vertical dotted lines on both are Argo CD synchronizations: they show which commit changed what.

## Saga alerts

The client sees a payment that the saga left in progress as a 202 response, not as an error, so `ClientErrorsHigh` will not notice it. The saga has its own rules, the group `highload.saga` in [deploy/k8s/alerts.yaml](../deploy/k8s/alerts.yaml):

| Alert | Condition | Severity |
|---|---|---|
| `PaymentsStuckInCreated` | the oldest payment in `created` has been waiting for more than 5 min, for 30 s: the bank did not answer, and recovery cannot learn its decision. The bank is down (the log says "Bank unavailable, recovery paused") or gives no answer about some payments only (the log says "decision lookup for payment" with their ids) | critical |
| `PaymentsRecoveryManualReview` | after five errors a specific payment is excluded from automatic retries and waits for manual review | critical |
| `PaymentsStuckInAuthorized` | the same for `authorized`: the bank holds the buyer's money, but the payment is neither captured nor voided | critical |
| `PaymentsVoidOwed` | a payment older than 5 min is `voided`, but the bank has not confirmed the void, for 30 s: the buyer's money may still be held. The bank does not answer the voids, or the merchant's circuit breaker is open (the log says "the bank still owes a confirmation" with the id and the reason). Payments in manual review are not counted | critical |
| `AntifraudFailingOpen` | more than 5% of the checks in the request end in fail open, window 2 min, for 5 min | warning |

On 9 December 2026 a [RecoveryDrill](../load/RecoveryDrill/README.md) was carried out in the local cluster with the synthetic payment `c15534ec-e0d5-4d13-9b94-57d8bf7dbdcf`. After five recovery errors the payment went to manual review, and `PaymentsRecoveryManualReview` fired; after the failure was turned off the payment ended with the status `declined`, the alert cleared, and at the time of the check the Ledger had no postings and no processing mark. (Since 24 December recovery gives such a payment the status `voided`, see [Decisions](decisions.md).) Argo CD synchronization was resumed. This is a check of one synthetic payment that was not sent to the bank; the report saved locally is excluded from Git.

In the previous run on 9 December the payment also completed, but the script did not see the alert clear within three minutes: after the rollout the series of the old pods still showed `1` in Prometheus. The alert cleared later. The scenario's waiting time was increased to eight minutes, and the repeated drill above completed successfully. Seeing old series does not mean that the payment remained in manual review.

- **Why 5 minutes.** The gauge shows the age of the oldest payment as the last recovery pass found it, and the passes run every 10 seconds: under load it follows a sawtooth pattern between 0 and 10 seconds. Recovery picks up a payment after 30 seconds. Five minutes is far above both: such a payment is waiting for something that is down.
- **Why `max`.** Only the recovery leader updates the gauge; the other instances show 0. The frozen value of a dead leader stays for another 5 minutes (item 7 in ["What the monitoring taught us"](#what-the-monitoring-taught-us)).
- **Why a share, not any fail open.** Fail open exists precisely so that a check that occasionally did not fit into 150 ms does not delay a payment. When the antifraud service is down, about half of the k6 payments pass without a check: the amounts are from ₽10 to ₽1000, and the threshold is ₽500. The others wait in `authorized`, and `PaymentsStuckInAuthorized` catches them. Fail open itself is a warning: the client does not wait, and the loss on each payment is bounded by the threshold.
- **Checked by a failure in the cluster.** The saga drills stopped the antifraud service for 450 s under a load of 50 payments per second. `PaymentsStuckInAuthorized` and `AntifraudFailingOpen` fired after 332 s, and `PaymentsStuckInCreated` stayed silent. The alerts cleared 212 and 152 s after the antifraud service came back. After the recovery fix it was 120–121 and 121–150 s in two runs ([report](load-testing.md#recovery-after-the-antifraud-service-comes-back)). `PaymentsStuckInAuthorized` may also fire up to 40 s earlier than 330 s: a payment that missed its decision in the request shortly before the failure is picked up by recovery only after 30 s, and it waits together with all the others. The age is counted from its creation.

The rules are checked by the `promtool` job in [manifests.yml](../.github/workflows/manifests.yml). Kubeconform checks the fields of a PrometheusRule, but to it PromQL is just strings. `promtool check rules` parses every expression and annotation template, and `promtool test rules` runs the saga rules on made-up series ([deploy/k8s/alerts.test.yaml](../deploy/k8s/alerts.test.yaml)): thresholds, windows, `for` and the text of the annotations. The promtool version is the same as that of Prometheus in the cluster. What the tests do not catch is a metric renamed in the code: the series in the tests are named by hand, so with a renamed metric the tests stay green while the alert stays silent. This is visible only in the cluster. One case of this kind is checked by the same job: every consumer group named in the alerts and dashboards must match `groupRegex` of Kafka Exporter ([kafka.yaml](../deploy/k8s/kafka.yaml)), otherwise it has no series.

### Recovery and Outbox leadership

An empty queue and a worker without a leader can both report zero queue age. Check the `highload.background` group in [alerts.yaml](../deploy/k8s/alerts.yaml) alongside the backlog alerts. Each Payments.Api instance exports [three metrics](../src/Payments.Api/Telemetry/PaymentsMetrics.cs) for each worker (`worker="recovery"` or `worker="outbox"`).

| Prometheus metric | Meaning |
|---|---|
| `payments_background_leader` | Gauge. The instance reports 1 while it holds the worker's advisory lock and 0 otherwise. |
| `payments_background_last_success_timestamp_seconds` | Gauge. Unix time of the last successful pass, in seconds. Zero on followers and until the first success under the current leader. |
| `payments_background_leadership_losses_total` | Counter. Losses of the lock session detected by this instance. Normal shutdown and failed attempts to acquire the lock do not count. A pod that dies abruptly may never report a loss. |

**What counts as a pass.** [Outbox](../src/Payments.Api/Outbox/OutboxRelay.cs) records success after a batch has been published and deleted or a poll finds no rows. [Recovery](../src/Payments.Api/Recovery/PaymentRecovery.cs) records a completed pass even when the queue is empty or an individual payment was deferred. A failed pass leaves the timestamp unchanged.

When the bank lookup or antifraud circuit opens, `pass.Unavailable` pauses that queue for `settings.Interval` without recording success. The other queues continue. Bank voids use a circuit per merchant, so one open circuit cannot pause the whole void queue. [Recovery reports the earliest](../src/Payments.Api/Telemetry/BackgroundWorkerMetrics.cs) of the latest successes for `Bank`, `BankVoid` and `Antifraud`. Until all three have succeeded it reports zero. One stalled queue is enough to trigger the alert. Use the logs to identify it.

**Freshness.** A dead pod stops pushing OTLP and may leave a final 1 in Prometheus. The recording rule `instance:payments_background_leader:active` accepts only a latest value of 1 within 45 s (three 15 s export intervals). This limits how long a former leader can hide a vacancy or appear alongside its successor.

| Alert | Condition and duration | Severity | First checks |
|---|---|---|---|
| `PaymentsBackgroundLeaderMissing` | No active leader for 1 min, including missing telemetry | critical | Check Payments.Api pods and OTLP delivery, then PostgreSQL connectivity through `ConnectionStrings:PaymentsLeader` if configured. |
| `PaymentsBackgroundLeaderMultiple` | More than one active leader for the same worker for 1 min | critical | Compare the reporting instances with PostgreSQL advisory locks and recent failovers. |
| `PaymentsBackgroundLeaderStalled` | For 2 min an active leader has no timestamp sample in the last 45 s, reports zero or reports a success at least 120 s old | warning | Check telemetry and queue ages. For Outbox check Kafka and database errors. For Recovery look for `recovery paused` and `Recovery pass failed`, then check the bank and antifraud. |
| `PaymentsBackgroundLeaderUnstable` | The sum of per-instance counter increases for one worker over 10 min stays at or above 3 for 30 s | warning | Check PostgreSQL failovers, network errors and lost lock sessions. |

With continuous exports, a stall after a successful pass usually fires **4–4½ min after that success** (120 s of age, 2 min pending, up to 30 s to the next evaluation). A new leader reporting zero starts the 2 min pending period on the first evaluation. A dependency outage can trigger the same warning as a hung worker.

### The metrics of the exporters are there

`KafkaExporterMetricsMissing` warns when Kafka Exporter responds but either topic offset metric is entirely absent or the sets of series differ for 5 minutes. It matches topic `current_offset` and `oldest_offset` by `topic, partition` and group `lag` and `current_offset` by `consumergroup, topic, partition`. Both comparisons run in both directions. Zero lag counts as a present series even on an empty partition.

Pairwise checks cannot detect both series disappearing together for one partition. A new group may have neither series before its first commit. `LedgerOffsetsMissing` and `WebhookKafkaOffsetsIncomplete` separately check for eight nonnegative lag series per expected topic. `HistoryOffsetsMissing` checks only partitions holding events. Remove the outer `count` from an `unless` query below to see the labels of each unmatched series.

`RedisMetricsUnavailable` counts a copy of Redis only when it gives both `redis_up` and `redis_evicted_keys_total`.

After an update of Strimzi or `redis_exporter`, and after a change of `groupRegex`, `topicRegex` or `metricRelabelings`, check the series themselves. No port-forward is needed:

```powershell
$k='job="kafka-exporter",topic=~"payments[.](captured|finalized)"'; $r='job="redis",namespace="highload"'
$checks=[ordered]@{
  "count(kafka_topic_partition_current_offset{$k})"=16
  "count(kafka_topic_partition_oldest_offset{$k})"=16
  "count(kafka_consumergroup_lag{$k,consumergroup=`"ledger`"})"=8
  "count(kafka_consumergroup_current_offset{$k,consumergroup=`"ledger`"})"=8
  "count(kafka_consumergroup_lag{$k,consumergroup=`"history`"})"=16
  "count(kafka_consumergroup_current_offset{$k,consumergroup=`"history`"})"=16
  "count(kafka_consumergroup_lag{$k,consumergroup=`"webhooks`"})"=16
  "count(kafka_consumergroup_current_offset{$k,consumergroup=`"webhooks`"})"=16
  "count(kafka_consumergroup_lag{$k} unless on (consumergroup, topic, partition) kafka_consumergroup_current_offset{$k})"=0
  "count(kafka_consumergroup_current_offset{$k} unless on (consumergroup, topic, partition) kafka_consumergroup_lag{$k})"=0
  "count(redis_up{$r} == 1)"=3
  "count(redis_evicted_keys_total{$r})"=3
}
$checks.GetEnumerator() | ForEach-Object {
  $u='/api/v1/namespaces/monitoring/services/monitoring-prometheus:9090/proxy/api/v1/query?query='+[uri]::EscapeDataString($_.Key)
  $a=kubectl get --raw $u | ConvertFrom-Json
  $n=if($a.status -ne 'success'){'ERROR'}elseif($a.data.result){[int]$a.data.result[0].value[1]}else{0}
  [pscustomobject]@{OK=($n -eq $_.Value);Found=$n;Expected=$_.Value;Query=$_.Key}
} | Format-Table -AutoSize -Wrap
```

Every row should say `True`. `ERROR` means that the query did not get through, not that the metric is missing. On a new cluster a group has fewer rows until it has committed an offset in every partition. On 31 December 2026 all nine original checks returned `True`.

## Decisions and why

### Ledger lag and availability

`LedgerConsumerBacklog` fires if the sum of `kafka_consumergroup_lag` of the `ledger` group and the topic `payments.captured` exceeds 1000 messages continuously for 2 minutes. The threshold is preliminary for the test environment and does not guarantee a processing time: it has to be refined from measurements and requirements. The lag by the offset saved in Kafka may include messages that are already written to PostgreSQL but not yet confirmed by the consumer. The Ledger's own metric counts unwritten messages and is shown on the chart next to it; after the Ledger stops it may not be updated.

`LedgerPartitionStalled` fires when events wait in a partition and no offset has been committed in it for 10 minutes; it names the partition. Each partition of the Ledger has a writer of its own, which repeats a failed batch without end while the others go on, so the total lag may never reach 1000. The payments of such a partition are captured and have no postings, so the severity is critical. The log of the Ledger says what the writer repeats (`Failed to write a batch`). Kafka in the cluster keeps events for 1 hour: if the partition stood longer, run the [reconciliation](#reconciling-the-ledger-with-paymentsapi---verify).

`LedgerUnavailable` reports that there have been no available replicas for a minute, even when the queue is empty. `LedgerAvailabilityMetricsMissing` detects a missing kube-state-metrics metric. `KafkaExporterUnavailable` reports a missing scrape target or an unavailable exporter. `LedgerOffsetsMissing` reports when the number of partitions with a value is not eight: some or all of them are missing, or the topic has grown (a new partition counts from its first committed offset, and the Ledger also logs a warning about it at startup); negative values are not considered correct. With a new consumer without saved offsets this warning is possible until the first commit. If the number of partitions changes, the threshold in the rule and in the tests has to be updated. Missing metrics do not mean a zero lag.

When an alert fires, first check `kubectl -n highload get pods -l app.kubernetes.io/name=ledger-service`, then the logs of the Ledger, PostgreSQL, Kafka and the exporter (`kubectl -n highload logs deployment/kafka-kafka-exporter`). Kafka offsets are kept for a limited time, and the topic in the cluster for up to an hour and 64 MiB per partition: at a high rate a lag may become a loss of events before the numeric threshold fires. In that case do not reset the offsets without working out the consequences for the journal.

In a local drill on 7 December 2026 a temporarily enabled exporter showed eight partitions with a zero lag. While all Ledger replicas were stopped, a test payment was captured, and the total lag grew to 1; after two replicas were restored it returned to 0. In the Ledger database this payment had three postings and one record in `processed_payments`. On 8 December, after a rollout, it was checked separately that `LedgerUnavailable` fired when the Ledger was stopped and cleared after it was restored.

On 8 December an automatic [LedgerDrill](../load/LedgerDrill/README.md) created three batches of test payments of 60 seconds each at a target rate of 20 requests/s. The total lag after the batches was 595, 856 and 1043 messages. `LedgerConsumerBacklog` fired, then the Ledger was restored to two replicas, Argo CD resumed synchronization, the lag fell to zero, and the alert cleared. A sample of 20 captured test payments had exactly three postings and one processing mark each. The checks of the HTTP requests sent passed, but k6 dropped 10, 1 and 0 iterations; this is a check of the alert's behavior, not a measurement of peak performance. The raw reports are saved locally in `load/reports/ledger-drill-20261208-192651-351462a625494ceb93420dd207498285/`, which is excluded from Git. Before that, the first attempt was cut short because the idempotency key exceeded the allowed length; the scenario restored the Ledger and Argo CD, and the key length was fixed.

The case of a group that has not committed an offset yet was not checked separately in the cluster; the logic for missing series was checked with `promtool` on synthetic data.

The user repeated the drill on 8 December 2026: after four batches the lag grew to 1695 messages, and `LedgerConsumerBacklog` fired and cleared after the Ledger was restored. The queue was processed, and all eight partitions were available; for a sample of 20 captured test payments, three postings and one processing mark were verified. All the requests sent passed the HTTP checks; k6 dropped 16, 0, 2 and 0 iterations by batch. The local report is `load/reports/ledger-drill-20261208-193944-c2d9101564754a00a6e69d31ae90a787/report.md`; the data of the test payments was left in the cluster.

| What | Why |
|---|---|
| The service metrics go over OTLP through the Collector, not through a scrape of `/metrics` | The services already send traces and logs over OTLP to the Aspire dashboard; the Collector hands one stream out to both places |
| `enableOTLPReceiver`, `outOfOrderTimeWindow: 5m` | OTLP batches arrive late, and without a window Prometheus drops such points |
| Retention 12 h, 1 GB, no disk | Enough to compare a run with the previous one. The cost: a restart of the Prometheus pod erases the history |
| The Grafana password is the Secret `grafana-admin`, which the Sealed Secrets controller creates from the SealedSecret in Git | The chart generates a random password on every render, and Argo CD renders the chart on every commit: the password would change with every push |
| `REQ_BASIC_AUTH_ENCODING: utf-8` for the Grafana sidecars | By default the sidecar encodes the password in Latin-1, and the password contains Cyrillic: the request to reload the dashboards failed, and so did the sidecar at startup |
| Prometheus, kube-state-metrics, Grafana and the Collector are on server-0 | The experiments stop worker nodes. An observer on such a node goes blind exactly at the moment of the failure |
| Counters are set to 0 at startup, and `service.instance.id` is the pod name | Otherwise a burst that falls into the first point of a new series is not visible on the charts |
| The dashboards are in git, not in the Grafana database | Grafana has no disk, and its database is created anew on every restart. A dashboard from git survives this and is changed through a commit |

### Events the Ledger has rejected

`LedgerEventsRejected` fires on the first event the Ledger refuses to book: the message is not the JSON of a payment, or a field is missing or out of range. The payment behind such an event is `captured` in Payments.Api and has no postings, so the severity is critical. The rule looks at the growth of `ledger_messages_malformed_total` over 15 minutes and then clears by itself. That does not mean the event is sorted out: the number of those left is `rejectedEvents` in `/invariants`, and the events are in the `ledger` database:

```sql
SELECT topic, partition, kafka_offset, message_timestamp_ms, reason,
       convert_from(payload, 'UTF8') AS event, rejected_at
FROM rejected_events WHERE resolved_at IS NULL ORDER BY rejected_at;
```

If a payload has a zero byte, `convert_from` fails; select `payload` as it is.

1. Find the payment in Payments.Api by `paymentId` and compare it with the event. Find out where the event came from: a bug in the producer spoils the next payments too.
2. Fix the cause and publish the correct event to `payments.captured`. A repeat is safe: the Ledger skips a payment that is already booked, and the history and the webhooks, which read the same topic, filter out repeats as well.
3. Make sure that the Ledger has booked the payment (put its `paymentId` here). The mark is written in one transaction with the postings, and unlike them it has an index on the payment:

```sql
SELECT EXISTS (SELECT FROM processed_payments WHERE payment_id = '00000000-0000-0000-0000-000000000000');
```

4. Only if the answer is `t`, mark the event. A payment without postings whose event is already marked is an error of the [reconciliation](#reconciling-the-ledger-with-paymentsapi---verify):

```sql
UPDATE rejected_events SET resolved_at = now()
WHERE topic = 'payments.captured' AND partition = 0 AND kafka_offset = 123
  AND message_timestamp_ms = 1234567890000 AND resolved_at IS NULL
RETURNING topic, partition, kafka_offset, message_timestamp_ms, reason, resolved_at;
```

Copy all four values of the key from the first query. The time of the message is needed because a topic that was deleted and created anew has the same offsets again: without it the command could mark two events. Exactly one row must come back; none means that the key is wrong or the event is already marked.

### Events the history has skipped

`HistoryEventsSkipped` fires on the first event History.Service must not write: not JSON, or a field that is missing or wrong. The event is skipped, and the ones after it are written. The rule looks at the growth of `history_messages_malformed_total` over 15 minutes and then clears by itself. The log has the partition, the offset and the reason (`Skipping malformed message at ...`), and there is no table as in the Ledger: PostgreSQL has the payment. Find out where the event came from, then run the backfill (`deploy/history-backfill.yaml`) and the reconciliation (`deploy/history-verify.yaml`).

`HistoryConsumerBacklog` fires when more than 1000 events wait for the history. `HistoryPartitionStalled` fires when events wait in a partition and no offset has been committed in it for 10 minutes, and names the topic and the partition: it sees a stop when there is little traffic, of all the partitions or of one. Both alerts read the offsets in Kafka through Kafka Exporter and not the metrics of History.Service: those vanish 5 minutes after a pod dies, and a hung consume loop leaves its lag at the last value. Kafka in the cluster keeps events for 1 hour: if the history stood longer, run the backfill after it is back. Where the group has never committed an offset there is no lag, and these two alerts do not see it; the next one does.

`HistoryOffsetsMissing` fires when a partition has held events for 5 minutes and the `history` group has no committed offset in it; it names the topic and the partition, and the time is counted for each one. This is a consumer that hung before its first commit, offsets that were lost, or a group that Kafka Exporter does not collect. An empty partition does not count: the history commits only where it has read something. When Kafka deletes the events after an hour, the alert clears although they are lost, so run the backfill in any case.

`HistoryUnavailable` fires after a minute without available replicas, even when nothing waits. The readiness probe checks MongoDB, so the alert also means that MongoDB may be away. `HistoryMetricsMissing` fires when the metrics of the service have been gone for 5 minutes, about 10 minutes after a pod dies: without them `HistoryEventsSkipped` is silent. If only this one fires, the service is running, and the place to look is the OpenTelemetry Collector.

### Reconciling the Ledger with Payments.Api (`--verify`)

`/invariants` checks only the journal itself. A payment that never reached the Ledger, or one booked with another amount, is found by `--verify`: it compares every `captured` payment with its postings both ways (the merchant, the amount, the fee, exactly one posting of each kind) and writes nothing.

```powershell
$env:ConnectionStrings__Payments = "Host=localhost;Port=5433;Database=payments;Username=postgres"
$env:ConnectionStrings__Ledger = "Host=localhost;Port=5433;Database=ledger;Username=postgres"
dotnet run --project src/Ledger.Service -c Release -- --verify
```

Npgsql takes the password from `pgpass.conf`, as it does for the services. In the cluster it is a one-off Job with the image that is deployed now (it must already support `--verify`):

```powershell
$image = kubectl -n highload get deployment ledger-service -o jsonpath='{.spec.template.spec.containers[0].image}'
$job = kubectl set image --local -f deploy/ledger-verify.yaml "ledger-verify=$image" -o yaml | kubectl create -f - -o jsonpath='{.metadata.name}'
kubectl -n highload wait --for=condition=complete "job/$job" --timeout=900s
kubectl -n highload logs "job/$job"
```

If the reconciliation finds a difference, the Job fails and `wait` runs until its timeout: read the log. The Job and its log are deleted after 7 days.

| Line of the report | What it means | Exit code 1 |
|---|---|---|
| `caught up while waiting` | The postings appeared during the wait (`Ledger__VerifySettleSeconds`, 30 by default) | no |
| `missing` | The payment is captured and has no postings, for no known reason | yes |
| `not booked, the event is rejected` | No postings; the event waits in `rejected_events` for a person | yes |
| `not booked, the event is resolved` | No postings, but the event is marked as resolved: the correct event was not sent or was not booked | yes |
| `mismatched` | The postings differ from the payment; the fields are named. `postings`: there is not one of each kind; `merchantAccount`, `clearingAccount`, `feeAccount`: an account with a wrong name; `partition`: the accounts belong to different partitions; `not captured any more`: the status was changed by hand during the wait | yes |
| `orphans` | There are postings, but the payment is not `captured` in Payments.Api | yes |
| `rejected events not sorted out` | All unresolved events, including those whose payment id cannot be read | yes |

For a lost payment, and for one whose event is resolved, publish the correct event to `payments.captured` again: a repeat is safe. Investigate the mismatched and the stray ones first: the journal is append-only, and postings must not be changed after the fact.

Ledger.Service creates the `rejected_events` table when it starts. If the new version has not run on this database yet, the reconciliation says so and works without the table: a payment without postings then counts as `missing`.

Run it after a load, not during one: while it reads, PostgreSQL cannot remove the old versions of rows. On 2 million payments (6 million postings) it took 4.8–5.2 s and 285 MB of temporary files on the database's disk (30 Dec 2026, PostgreSQL 16 in a cloud container, 6 runs, the postings stored in the order of the payments). That was before the account names were compared: reading them made the Ledger query about 1 s longer on the same data (6.5–8.0 s against 5.3–6.6 s). It has not been measured on the laptop.

Of the payments without postings the reconciliation keeps only the ids, and after the wait it reads all the postings once more, but compares only those of these payments. On the same 2 million payments its memory peaked at 104 MB when 1 million had no postings at first and got them during the wait, 118 MB when the same million was lost, and 134 MB when all 2 million came during the wait (30 Dec 2026, one run each, a .NET heap limit of 384 MB, as in a pod with 512 MB). The version that kept the payments and the postings ran out of memory on the first of these cases.

## Metrics and lag in the local cluster

What the metrics show in a local run ([docs/running.md](running.md), step 7: the telemetry is at http://localhost:18888).

The lag of the asynchronous part is shown by three metrics: `payments.outbox.oldest_age` is how long the oldest outbox row has been waiting, `ledger.consumer.lag` is how many messages of a partition are not in the journal yet, and `ledger.payment.delay` is how long a payment takes from its capture in Payments.Api to the write to the journal. `ledger.consumer.lag`, `ledger.payment.delay` and `ledger.batch.*` have the tag `partition`: an overload of one partition is visible only when broken down by it and is lost in the sum. `payments.outbox.oldest_age` and `ledger.consumer.lag` are gauges, that is, snapshots at the moment of export, and by default metrics are exported once every 60 seconds (`OTEL_METRIC_EXPORT_INTERVAL`): on a chart they have one point per minute.

The saga is shown by five more metrics:
- `payments.antifraud.decisions`: the antifraud service's decisions, tag `outcome`: `allow`, `deny` or `unknown`;
- `payments.antifraud.fail_open`: payments captured without an antifraud decision; happens only in the request;
- `payments.voided`: voided payments, tag `reason`: `antifraud_deny` means the antifraud service denied (counted when `voided` is written, before the bank answers the void), `bank_voided` means the bank itself answered that the authorization had already been voided, and `timeout_reversal` means the bank did not know about the payment and recovery voided it;
- `payments.left_in_progress`: sagas that left a payment in progress, tag `waits_for`: `bank` or `antifraud`;
- `payments.in_progress.oldest_age`: a gauge of how long the oldest payment has been waiting in `created` and in `authorized` (tag `status`). The value `void_owed` is the age of the oldest `voided` payment whose void the bank has not confirmed, without those in manual review. The recovery leader updates it after every pass, and the other instances show 0, so the maximum across instances is taken. Under load it follows a sawtooth pattern between 0 and 10 seconds, the recovery interval.

Decisions, cancellations and payments left in progress also have the tag `path`: the saga was driven by the request (`request`) or by recovery (`recovery`). The antifraud service's response time is the standard metric `http.client.request.duration`: locally the bank and the antifraud service are both on `localhost`, and `server.port` tells them apart (5300 and 5400); in the cluster it is `server.address`. The saga alerts in the cluster are in [Saga alerts](#saga-alerts).

The batched insert of payments (stage 7) is shown by six metrics; there are no Grafana panels for them yet:
- `payments.insert.batch.size`: how many payments were in a command the database executed; failed commands are not included;
- `payments.insert.split`: batches the database rejected because of one row; their payments were inserted one by one;
- `payments.insert.queue.depth`: a gauge of how many places in the queue are taken. Requests canceled by the client while already in the queue are included too: they hold their place until the next batch. When it reaches `InsertBatching:QueueCapacity`, new requests get 503;
- `payments.insert.wait`: how long a payment waited for its command: the window or the previous batch. If the database rejected the batch, the time runs until its separate insert;
- `payments.insert.overflow`: payments answered with 503: the queue is full, the service is stopping or its writer crashed;
- `payments.insert.outcome_unknown`: inserts sent a second time because the database's response did not arrive.

Writing status transitions in batches (stage 7) is shown by four metrics with the tag `status`: `authorized` or `captured`. There are no panels for them yet either:
- `payments.transition.batch.size`: how many payments were in a command the database executed;
- `payments.transition.wait`: how long a transition waited for its command, that is, for the end of the previous one;
- `payments.transition.alone`: transitions that the batch did not write and the saga wrote itself: another transaction held the row, or the database rejected the batch. A payment already moved by someone else is not included;
- `payments.transition.outcome_unknown`: batches sent a second time because the database's response did not arrive.

The parallel Ledger writers (stage 7) added the gauge `ledger.consumer.unwritten` with the tag `partition`: how many messages of a partition have been read from Kafka and not written yet. While the writer keeps up, this is units or dozens. If the number has reached the limit, the partition's writer cannot keep up and its reading is paused: the limit is `Consumer:MaxUnwrittenPerPartition` or the partition's share of `Consumer:MaxUnwritten`, whichever is smaller. `ledger.consumer.lag` of such a partition keeps growing: while it is paused, the service asks the broker for the partition's end separately. Since this stage `ledger.batch.duration` covers only the write to the database, without the offset commit, which is now one for all partitions. There are no panels for them yet.

The Ledger lag as the broker sees it, by committed offsets:
```powershell
docker exec payments-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ledger
```
The `LAG` column is the partition's messages after the Ledger's last commit. `LedgerLagAsync` in the end-to-end tests calculates the lag in the same way. The command works even when the Ledger is down: at that time there is nobody to send the metric `ledger.consumer.lag`.

### The trace of a payment through Kafka

The metric `ledger.payment.delay` tells how long a payment took to reach the journal, and the trace tells where that time went. In the telemetry dashboard (http://localhost:18888) open the trace of `POST /payments`: it goes on after the response to the client. An example from the cloud check of 28 Dec 2026, 500 payments per second:

| Start, ms | Duration, ms | Service | Span |
|---:|---:|---|---|
| 0.0 | 55.2 | payments-api | `POST /payments` |
| 1.2 | 1.6 | payments-api | `payment insert batch` |
| 53.6 | 0.6 | payments-api | `payment authorized batch` |
| 54.2 | 1.0 | payments-api | `payment captured batch` |
| 59.4 | 6.6 | payments-api | `outbox publish` |
| 65.0 | 22.8 | ledger-service | `ledger batch` |
| 86.1 | 1.7 | ledger-service | the command that writes the journal |

- From the end of `payment captured batch` to the start of `outbox publish` the event waited in the outbox.
- `outbox publish` is sending the batch to Kafka and deleting its rows from the outbox. If the whole batch went to one topic, `messaging.destination.name` names it; a mixed batch does not have this tag and has the number of messages for each topic instead: `outbox.message_count.payments.captured` and `outbox.message_count.payments.finalized`.
- `ledger batch` begins when the Ledger has read the first payment of the batch, not when the command starts. The gap before the command is the wait for other payments (`Consumer:MaxBatchDelayMs`, 20 ms) or for the previous batch. A command repeated after an error is one more span inside the same one.
- Two `outbox publish` spans in one trace mean that the event was published twice.

If a batch has several sampled payments, its span lies in the trace of the first one, and the others show the batch through a link. On one machine the services share a clock; in the cluster the clock difference between nodes shifts the Ledger's spans. The other limits are in [limitations](limitations.md). To stop passing the context on, set `PaymentStore:TraceEvents` to `false`.

## Experiments: a node failure under load

[load/node-failure.ps1](../load/node-failure.ps1) moves one Payments.Api replica to the chosen node, gives 200 payments per second for 150 seconds, stops the node's container after 30 seconds (as if the machine had died) and starts it again after 90 seconds. Before the experiments the single instances (Traefik, bank-emulator, Redis, metrics-server and one of the two CoreDNS replicas) were moved to server-0: otherwise the node failure mixes with the failure of the only replica of an important service. Kafka cannot be moved: its volume (local-path) is on agent-1.

### The node with a Payments.Api replica (agent-0)

![Traefik and the nodes during the failure of agent-0](img/obs-agent0-down-traefik-nodes.png)

- **Traefik's retries hid almost everything.** 9,667 attempts got 504: the pod on the stopped node did not accept a connection within 1 s. The peak was about 180 failed attempts per second against a few 5xx responses to the client.
- **Kubernetes noticed the failure after 49 seconds**: stop at 06:15:02, NotReady at 06:15:51. All that time the pod stayed in the load balancing. After another 37 seconds (`tolerationSeconds: 30`) the pod was deleted, and the replacement was ready at 06:16:41.
- **One replica held everything.** For the first ~55 seconds the whole flow went to the replica on server-0: CPU usage at six times the pod's CPU request, the pool 16 of 16, p99 up to 3 s, 2,636 responses with 202. Then recovery declined these payments: the bank had made no decision on them.
- **The client**: 419 errors out of 28,635 (1.46%), 1,366 dropped iterations, p99 6.45 s. There were about a hundred 5xx responses; the rest are 60-second waits of requests sent at the moment of the stop. They are not on the Traefik charts: they got stuck lower, in the k3d load balancer, which sends connections to all three nodes.

![Payments during the failure of agent-0](img/obs-agent0-down-payments.png)

### The node with Kafka and the Ledger (agent-1): before and after

The first run showed that the outbox works but new replicas do not start. After the fix there was a second run.

| | Before | After |
|---|---|---|
| Restarts of new Payments.Api replicas | 2–4 each | 0 |
| Replicas ready while Kafka is down | 1 | 4 |
| Peak CPU load of a replica | 800% | ~540% |
| Traefik attempts with 504 | 10,064 | 4,480 |
| Client errors | 446 (1.50%) | 133 (0.46%) |
| The longest request | 60 s (the k6 timeout) | 14 s |

Before the fix:

![Replicas and HPA before the fix](img/obs-agent1-kafka-down-replicas-hpa.png)

After:

![Replicas and HPA after the fix](img/obs-agent1-kafka-down-v2-replicas-hpa.png)

- **The outbox worked in both runs.** Intake went at about 200 payments per second; the outbox age grew to ~2.5 minutes; when Kafka came back, the relay sent the backlog at ~460–510 messages per second, and the Ledger wrote ~450–500 per second.
- **Why the replicas did not start.** At startup Payments.Api created the topic in Kafka and crashed without it. The service could accept payments without Kafka but could not start without it: during the Kafka failure one replica held the whole flow. Now the outbox relay creates the topic before the first message, and the start does not depend on Kafka.
- **The dropped iterations: catching up has nothing to do with them.** In the second run k6 dropped 1,340 iterations. The first explanation: sending the backlog and writing it to the journal take Postgres and cores away from the intake of new payments. The check was a run with a relay pause of 1 s after each batch (`Outbox:BusyDelayMs`, about 250 messages per second instead of ~500). There were just as many drops: 1,516. The timing does not fit either: k6 ran out of its 500 virtual users while Kafka was still down and the relay was sending nothing, and during the catch-up the flow of 201 responses was full. The pause setting stayed in the code, turned off. Where the drops really came from is in the next section.

![The asynchronous part after the fix](img/obs-agent1-kafka-down-v2-async.png)

### Failure detection time: 50 s → 20 s

Until Kubernetes declares a node NotReady, the pod on it stays in the load balancing: Traefik sends it its share of requests, and each such attempt waits a second for a connection (`dialTimeout`) and goes to a retry. The time is set by `node-monitor-grace-period` of kube-controller-manager, 50 s by default. A Traefik health check will not help here: both the active and the passive check exist in its CRD only for services of the ExternalName type, and for ordinary Services it relies on Kubernetes. The time was reduced to 20 s, two missed heartbeats (the kubelet updates its Lease once every 10 s); how to set it is in [deploy/k8s/README.md](../deploy/k8s/README.md).

The failure of agent-1 with Kafka; the times are from the script's log, which records the state every ~6 s:

| | 50 s, 200/s | 20 s, 200/s | 20 s, 100/s |
|---|---|---|---|
| From the stop to NotReady | 49 s | 13 s | 15 s |
| From the stop to ready replacements | 86 s | 60 s | 55 s |
| Traefik attempts with 504 | 5,744 | 2,402 | 941 |
| Client errors | 120 (0.42%) | 287 (1.00%) | 28 (0.18%) |
| Dropped iterations | 1,516 | 1,577 | 37 |

- **Detection became 3–4 times faster**, and there were 2.4 times fewer attempts to the dead pod at the same load.
- **The drops at 200/s are not the failure but the limit of the cluster.** In the "20 s, 200/s" run k6 ran out of VUs 10 seconds before the node was stopped, with two healthy replicas. A control run without a failure right after it: 823 drops in a minute; a few minutes later, on a warmed-up cluster, 152 in two minutes and not a single error, with all the drops in the first seconds, until HPA added replicas. The three k3d nodes together take about 600% CPU out of the laptop's 800% even without k6: at 200/s there is no reserve for losing a third of the capacity.
- **At 100/s the client hardly sees the node failure:** 37 drops, 28 errors out of 14,963, p99 2.3 s.
- **The cost of a short timeout.** A node that is silent for longer than 20 s is considered dead. A restart of the server-0 container showed this: while it was coming up, Traefik, Redis, bank-emulator and CoreDNS were evicted to agent-1. In production the cost is the same: false failures when a node is overloaded or the network has a short outage, so the time is chosen to suit the network rather than set to the minimum.

### Alerts in the same experiment

Five rules, each answering the question "has someone already been hurt or is about to be", not "is something unusual":

| Alert | Condition | Severity |
|---|---|---|
| `PaymentsApiAttemptsFailing` | Traefik attempts to Payments.Api with 502/504 more often than 1/s, for 15 s | warning |
| `ClientErrorsHigh` | more than 1% of responses to clients are 5xx, for 1 min | critical |
| `OutboxBacklog` | the oldest message in the outbox has been waiting for more than 60 s, for 30 s | critical |
| `NodeNotReady` | a node is not Ready, for 30 s | critical |
| `PodCrashLooping` | a container is in `CrashLoopBackOff`, for 1 min | warning |

The failure of agent-1 with Kafka, 200 payments per second, detection time 20 s. The node was stopped at 16:26:58 and started at 16:28:29. The times are from `ALERTS_FOR_STATE` (the transition to pending) and `ALERTS{alertstate="firing"}`; the rules are evaluated once every 30 s, hence the step:

| Alert | Pending | Firing | Cleared |
|---|---|---|---|
| `PaymentsApiAttemptsFailing` | +23 s | +53 s | +83 s |
| `NodeNotReady` | +24 s | +55 s | +115 s |
| `OutboxBacklog` | +85 s | +115 s | +175 s |
| `ClientErrorsHigh` | +23 s | — | — |
| `PodCrashLooping` | — | — | — |

- **The early signal is no longer early.** `PaymentsApiAttemptsFailing` was conceived as an alert that gets ahead of Kubernetes: attempts to a dead pod fail at once, while NotReady came after 49 s. With the 20-second time the node became NotReady after ~21 s, and both alerts fired two seconds apart. It cleared before all the others: 30 s after NotReady the pod was evicted, and the attempts to it ended.
- **The delay of an alert is set by `for` and the evaluation step, not by the metric.** The condition was met after 23 s and the alert fired after 53: 15–30 s of waiting for `for` and up to 30 s until the next evaluation. Faster would be `evaluationInterval: 15s` and a shorter `for`, at the cost of false alarms.
- **`ClientErrorsHigh` did not fire, and that is right.** 5xx responses to clients exceeded 1% for a moment but did not stay there for a minute: Traefik's retries hid almost everything, and over the run the client got 0.43% errors. An alert that fired on this spike would wake the on-call engineer on every rollout.
- **`OutboxBacklog` cleared about a minute and a half after the node came back:** while Kafka was coming up and the relay was working through the queue.
- **`PodCrashLooping` stayed silent:** after the fixes the replicas do not crash during a failure.

## What the monitoring taught us

1. **The observer goes down together with the observed.** In the first experiment kube-state-metrics was on the stopped node: the panels of nodes, replicas and HPA broke off exactly at the moment of the failure, and the node never turned red. The monitoring is pinned to server-0; in production that would be separate nodes or Prometheus in HA.

   ![A gap in the node panel](img/obs-agent1-down-traefik-nodes.png)

2. **A metric that does not exist.** The panel "retries on another pod" was built on `traefik_service_retries_total`, but the retry middleware does not write this counter at all: in the Traefik code it is created without listeners, with the comment `TODO missing metrics`. It was replaced with a comparison of 5xx attempts with 5xx responses to the client.
3. **"0" instead of "No data" hides a breakage.** This is what hid the previous item. `noValue: "0"` is left only where the metric certainly exists.
4. **Stacking hides a small series.** With stacking, the 202 line lay right on top of the 201 line and painted over it: it looked as if almost all responses were 202. The response codes are now unstacked.
5. **The first point of a series does not count.** `rate()` is the difference between points. The new outbox leader had sent nothing before the Kafka failure, and the whole accumulated backlog fell into the first point of its counter: the chart had no catch-up wave. Now all counters are set to 0 at startup, and `service.instance.id` is the pod name, so that a container restart continues the series. This cannot be done with a histogram: the chart still will not show the delay of the first batch after a long idle period of the Ledger.
6. **A zero set before the start goes nowhere.** The first version set the zeros before `app.Run()`, but the OpenTelemetry SDK starts listening to counters only when the host starts. Now it is done on `ApplicationStarted`.
7. **The last value stays for 5 minutes.** Series from OTLP have no staleness markers: after a pod dies, Prometheus keeps showing its last value for another 5 minutes. Lag lines frozen for 5 minutes are a dead Ledger, not a still one.
8. **A short run lies about the rate.** A one-minute run with a `rate` window of a minute gives a triangle with its top below the real rate, not a plateau. For screenshots, use runs of 5 minutes.
9. **DNS is a dependency too.** One of the two CoreDNS replicas died together with the node, and until it was removed from the Service (the same ~50 seconds), half of the DNS queries hung. New HPA replicas crashed at startup on resolving the Postgres address. Now the connection to Postgres at startup is retried for up to 20 seconds; in production NodeLocal DNSCache is installed.
10. **An overloaded cluster passes itself off as a failure.** The drops in the node failure experiments were first blamed on the catch-up, then on the detection time, while a noticeable part of them was simply the laptop's limit at 200/s. Before an experiment with a failure you need the same run without one: whatever it shows does not belong to the failure. The same goes for the pool panel: it takes the maximum across replicas, and the frozen value of a dead pod (item 7) showed 15 used connections out of 16 for 5 minutes in a cluster without load.

11. **An update changed where the telemetry is kept.** Dependabot raised the Aspire dashboard from 9.0 to 13.6, and since 13.6 the dashboard keeps telemetry in SQLite rather than in memory. Started on its own, without AppHost, it keeps it in a temporary database in a temporary folder, that is, in the pod's `/tmp`. `/tmp` had a limit of 64 MB: the pods' root file system is read-only, and `/tmp` is the only place for writing. The database outgrew the limit, and the kubelet evicted the pod three times in 17 hours, with the message "Usage of EmptyDir volume "tmp" exceeds the limit "64Mi"". All the telemetry disappeared together with the pod, and this became noticeable only when the traces of a run vanished from the dashboard. The limit was raised to 1 GiB (`deploy/k8s/dashboard.yaml`). The local setup in `docker-compose.yml` was not affected: the dashboard there is 9.0, and `/tmp` has no limit.

12. **One retention time is set, and another holds.** In `deploy/monitoring/values.yaml` Prometheus has `retention: 12h` and `retentionSize: 1GB`. Prometheus also counts the WAL with fresh in-memory data towards the size limit, and the platform had about half a gigabyte of it. Every two-hour block cut from the fresh data was deleted at once: `prometheus_tsdb_size_retentions_total` was 10, by time 0, and the blocks on disk took 0 bytes. Prometheus kept from one to three hours instead of twelve. This became noticeable in the middle of an investigation, when the history of a run two hours old disappeared and queries for that time began to return nothing. About half of the 152,000 series came from the k3s API server: through it the single k3s process serves the metrics of the whole control plane, `apiserver_*`, `etcd_request_*`, `scheduler_*`, `workqueue_*`. The cluster's dashboards and alerts do not use them, and their collection is turned off (`kubeApiServer: enabled: false`), as for the other control plane components. To check that retention works: `prometheus_tsdb_storage_blocks_bytes` is above zero, and `prometheus_tsdb_lowest_timestamp_seconds` is older than three hours.

## What is simplified compared with production

- One Prometheus without a disk and without HA; in production, persistent storage and two replicas or Thanos/Mimir.
- The alerts go to one Telegram chat, and warning and critical differ only in how often they are repeated. In production, on-call duty with escalation, separate channels for warning and critical, and a runbook in every alert.
- The monitoring is pinned to the control plane, not to separate nodes.
- Logs and traces are in the temporary database of the Aspire dashboard, which disappears together with its pod, not in Loki and Tempo.

## How to reproduce

```powershell
# Grafana: login admin, password from the Secret grafana-admin
while ($true) { kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80; Start-Sleep 2 }

# A plateau of 200/s for the "Payments" dashboard and HPA
k6 run -e BASE_URL=http://localhost:8080 -e DURATION=5m load/payments.js

# Node failure: first check that Traefik, bank-emulator and CoreDNS are not on the node
# First the same run without a failure: its drops do not belong to the failure
k6 run -e BASE_URL=http://localhost:8080 -e DURATION=2m load/payments.js
kubectl get pods -A -o wide --field-selector spec.nodeName=k3d-highload-agent-0
.\load\node-failure.ps1 -Node k3d-highload-agent-0 -Log node-failure-agent0.log
.\load\node-failure.ps1 -Node k3d-highload-agent-1 -Log node-failure-agent1.log
.\load\node-failure.ps1 -Rate 100 -Log node-failure-rate100.log      # half the load: a failure without a CPU shortage
# Alerts: the rules and their state at http://localhost:9090/alerts, the firing time by a query
kubectl -n monitoring port-forward svc/monitoring-prometheus 9090:9090
#   min_over_time(timestamp(ALERTS{alertstate="firing"})[30m:5s])
```

It is easier to take screenshots for the documentation in kiosk mode: `&kiosk` at the end of the dashboard's address.
