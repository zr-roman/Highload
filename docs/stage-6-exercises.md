# Stage 6: test results and verification commands

**English** | [Русский](stage-6-exercises.ru.md)

Historical results and reconciliation commands moved from the [stage plan](stage-6.md). They describe specific runs and do not automatically confirm the current state of the cluster.

## Summary of checks

| Date | What was checked | Result | What is confirmed, and limitations |
|---|---|---|---|
| 14 Dec 2026 | [Stopping the consumer](#task-5-processing-after-the-consumer-was-stopped) | After recovery one `pending` delivery was created. | The accumulated event was processed; a failure exactly between the write and the Kafka commit was not observed in the cluster. |
| 14 Dec 2026 | [Hanging receiver and query plan](#task-6-a-hanging-receiver-and-the-delivery-query-plan) | All six control and parallel deliveries to an ordinary receiver ended with 204; the query plan on a backlog of 100,000 deliveries was checked separately. | No complete blocking in a small functional drill; the load profile and the cost of the global lock are not confirmed. |
| 14 Dec 2026 | [Retries, DLQ and breaker](#task-7-retries-dlq-and-breaker) | The delivery moved to `dead` and after a replay was delivered with 204; the breaker closed. | A scenario with shortened intervals was checked; the first attempt after the replay failed for an unrecorded reason. |
| 15 Dec 2026 | [Subscription through the API and the internal sink](#task-8-subscription-through-the-api-and-delivery-to-the-sink) | A signed `captured` was delivered on the first attempt with HTTP 204. | An internal receiver was checked; this run did not check external HTTPS. |
| 15 Dec 2026 | [Metrics and alert](#task-9-observability) | Collection, the queue and the overdue alert were checked. | The details and the bounds of the check are in the [observability report](observability.md#webhooks). |
| 15 Dec 2026 | Smoke and real `declined` / `voided` | The signed events were accepted by the sink, and the Ledger and the bank's decisions were checked. | Real outcomes were checked on the internal sink; the identifiers and conditions are [below](#task-11-smoke-and-final-statuses). |
| 15 Dec 2026 | [Failures and preliminary load](#task-12-failure-drills-and-preliminary-load) | An unavailable sink and deletion of the service's Pod and of one broker were checked; preliminary series were run. | Total unavailability of Kafka, a received duplicate and the target load profile are not confirmed. |
| 18 Dec 2026 | Full smoke test with the overlay | `captured`, `declined`, `voided` passed in 30.1 s; after the restore the guard passed and Argo CD was `Synced / Healthy`. | The internal sink and the state of the bank and the Ledger were checked; this is not a check of external HTTPS. |
| 18 Dec 2026 | Readiness with Kafka unavailable | In an isolated instance `/healthz` returned 200 and `/readyz` returned 503. | The initial state during a Kafka failure; dynamic recovery was not checked. |
| 18 Dec 2026 | Image signature | `cosign verify` passed for the digest `sha256:32d5a8bb2f4aef8e4985885a798a37b56b8718d5ec7cd7135ccae5a9592011cd` with the identity of the workflow `backend-ci.yml` on the `main` branch. | The certificate, the claims and the transparency log entry were verified for this digest, not for future images. |
| 18 Dec 2026 | [External HTTPS](#external-https-receiver) | The first `captured` was delivered on the second attempt, and three more on the first; all with HTTP 204 and a signature check. | Delivery of four specific `captured` events was checked; external `declined` / `voided` were not checked separately. |
| 19 Dec 2026 | No temporary resources in `highload`: `kubectl -n highload get pod,networkpolicy,deployment,job --show-labels`, plus a separate search for the name `webhook-dns-probe` in the output of `get pod,networkpolicy`. | There are no resources with `webhook-dns-probe`, `probe`, `dns`, `readyz`, `tmp` or `diag` in the name; of the webhook resources only the regular Deployments `webhook-service` and `webhook-sink` and their policies remain. | A check by names and labels; the content of the policies was not compared. The output contained finished history Jobs and two failed `history-verify` Jobs from earlier days: they are unrelated to webhooks. |

Failed attempts: earlier requests to create an external subscription got a 400; in one case the tunnel name did not resolve locally or in the Kafka Pod. The cause of the service's response is not established. Now a name that is not found in DNS gets a `400` with a hint, and a timeout or a temporary DNS failure gets a `503`; the category goes to the log as `dns_not_found`, `timeout` or `dns`, which will make it possible to confirm the cause. The first attempt at the `/readyz` drill did not reach the check because the connection to PostgreSQL was refused; the subsequent isolated check is shown in the table. The temporary resources were deleted after the checks; the absence of leftovers was confirmed on 19 Dec 2026 (see the table).

## webhook-service restarts at startup

On 19 Dec 2026 `webhook-service` showed `RESTARTS 1` after startup. Later the counter showed 2: both restarts happened in the first seconds after the Pod started at 12:51:44 UTC.

**How the log was collected.** By 20 Dec Docker Desktop had been stopped, so `kubectl logs --previous` was not available. After Docker was started, the log of the crashed container was copied straight from the node (`/var/log/pods/highload_webhook-service-.../webhook-service/1.log` on `k3d-highload-agent-0`) before the kubelet deleted it. The log of the very first container (`0.log`) was already gone: the kubelet keeps only one dead container. The files are in `load/reports/webhook-restart-20261220-235055`.

**What the log shows.** At 12:51:48 UTC: `webhook schema initialization failed ... 10.43.126.247:5432 (pg-rw): connect: connection refused`. A refused connection to the ClusterIP means that the Service `pg-rw` had no ready primary. The next start at 12:52:00 went through the migrations and began listening on its ports.

**A rerun on 20 Dec.** After the cluster was started, the same Pod went into `CrashLoopBackOff` (Restart Count 3) with the error `lookup pg-rw on 10.43.0.10:53: server misbehaving`: DNS and PostgreSQL were still coming up.

**Cause.** `main.go` applied the migrations once and exited with code 1 on any error. Waiting for the database was left to Kubernetes restarts, whose delay grows to minutes.

**What was done (21 Dec 2026).** At startup the service now retries transient errors only: the server did not answer (connection refused, DNS, timeout) or answered `57P03`, "the database is starting up". It retries after 1, 2, 4 and 8 s, then every 10 s. The whole loop, including the attempts themselves, is limited by `WEBHOOK_STARTUP_DB_WAIT` (60 s in the manifest, up to 2 minutes allowed, and `0s` brings back the previous fast failure). Only explicitly recognized cases are retried (`*net.DNSError`, `*net.OpError` with `Op == "dial"`, an attempt timeout, `57P03`). Everything else, including TLS and certificate errors, other server responses and an error of the migration itself, stops the service at once: pgx wraps both a wrong password (`28P01`) and the server's rejection of TLS in `*pgconn.ConnectError` (both were checked on a local PostgreSQL), so the error type alone is not enough. The certificate error was checked by a test with a local server and a self-signed certificate. `startupProbe` was raised to 150 s, longer than the upper bound of the setting, so that the probe does not cut the wait short. The overall limit, the alignment with the probe and the narrow list of transient errors came from the comments of two review rounds: in the first version the time of the attempts did not count towards the limit, and any connection error was retried. This has not been checked on k3d yet ([backlog](backlog.md#webhooks-open-checks-of-stage-6)). Why `pg-rw` was unavailable on 19 Dec is not established.

## Task 5. Processing after the consumer was stopped

On 14 December 2026 the consumer on k3d was stopped, the test payment `01a2760f-6dad-7a26-ba38-566305221484` of merchant `1727182955` was created, and we waited for `captured`. While the consumer was stopped there were no deliveries for the payment; after recovery a single `payment.captured` record appeared with the status `pending`. Argo CD returned to `Synced` / `Healthy`. This checks processing of an accumulated event after a stop; a forced failure between the database write and the offset commit was not checked in the cluster by this drill and is covered by a local integration test.

**An isolated drill on k3d, 18 December 2026.** Isolated Kafka 4.3.2 and PostgreSQL 17 instances were started in a separate namespace. The test `Test_Crash_After_Store_Before_Kafka_Commit` created a synthetic event only in the separate Kafka, wrote a delivery through `inbox.Store` and crashed the process before the offset commit. A new process of the same group read partition 0, offset 0 again; the repeated write left a single delivery `evt_00000000-0000-4000-8000-000000000091`, after which offset 1 was committed. The check passed three times; the final version, with an explicit offset check and protection against an accidental run, took 65.14 s. This is a targeted drill of a test consumer with the same write code, not a forced failure of the running `webhook-service` or a check of its batch loop. The Kafka and the database of the running platform were not used.

## Task 6. A hanging receiver and the delivery query plan

**A repeated check of the plan on k3d, 18 December 2026.** In a separate network-isolated PostgreSQL 17 instance, the test `TestClaimPlanWithHundredThousandBlockedDeliveries` repeated `EXPLAIN ANALYZE` of the actual select with 100,000 pending deliveries. With the URL busy, 7 delivery rows were examined in 3.073 ms; with the URL released, 6 rows in 2.300 ms. The test passed. This checks the plan on a separate database with a small number of subscriptions; it is neither a five-minute load series nor a measurement of several replicas.

**A preliminary measurement in a separate PostgreSQL 17 instance on k3d, 18 December 2026.** The test `Test_Queue_Storage_Experiment` made three pairs of short runs of 200 deliveries each, with four workers and two `Runner` objects in one process; in the hot profile, 100,000 deliveries for a busy address were waiting. In the three runs without this backlog, the p99 of the sampled advisory lock wait was 92.63 / 109.57 / 88.59 ms; with the backlog it was 58.92 / 78.55 / 84.47 ms (89–95 samples per run). All 200 control tasks finished in every run. This is a short synthetic experiment with a single PostgreSQL instance that has no synchronous replica, not a five-minute load series with several Pods and not proof of steady queue growth. The values exceed the preliminary threshold of 50 ms, but by themselves they do not show the cause of the wait and do not confirm the load criterion of [backlog 14](backlog.md#14-the-webhook-queue-lock-and-a-hot-receiver).

**The query plan:** schema version 3 replaces the global queue indexes with per-merchant indexes. When leasing, busy URLs are excluded first, and then the first jobs of suitable subscriptions are picked through the indexes. In a test PostgreSQL 17 instance with 100,000 pending records of one merchant and a busy shared URL, `EXPLAIN ANALYZE` of the actual query examined 5 rows of the deliveries table and picked another merchant; after the URL was released, 4 rows. This checks the plan on a separate test database with three subscriptions and is not a load measurement. The transaction still uses the global advisory lock; its cost with a large number of subscriptions was not measured separately.

**The drill in the cluster, 14 December 2026.** k3d on the laptop, `webhook-service` and `webhook-sink` images with the tag `ed0a238541f0`, repository configuration `5f5af887ffca`. A temporary second sink ran in `hang` mode; separate test subscriptions were created for it and for the regular sink. Three control payments were created, then four for the hanging receiver and three for the ordinary one. Throughout the second series the hanging receiver had one delivery `in_flight`; the other three were `pending`. All six control and parallel notifications to the ordinary receiver were delivered with a 204 response. The interval between creating a `deliveries` record and updating it to `delivered` was 0.801 / 0.775 / 0.721 s before the hang and 0.592 / 0.538 / 0.515 s during it. The sample is small; this is a functional check that there is no complete blocking, not a conclusive load measurement or an estimate of p99.

After the check, the original address list and the Argo CD synchronization were restored and the temporary resources deleted. The subscription of the hanging receiver `1469976162` was disabled, and its four test deliveries were left in the database; at the time of the drill one of them remained `in_flight` with an expired lease. After the rollout, migration 4 moves such unfinished deliveries of disabled subscriptions to `dead`. The six deliveries of merchant `1584237220` had the status `delivered`. To check the times in the same cluster: `kubectl -n highload exec pg-1 -c postgres -- psql -U postgres -d webhooks -c "SELECT payment_id,status,round(extract(epoch FROM (updated_at-created_at))::numeric,3) AS seconds FROM deliveries WHERE merchant_id=1584237220 ORDER BY created_at;"` (if the primary has changed, find it first with `kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'`). Repeating the full drill requires deploying a separate sink in `hang` mode again and temporarily allowing its address; the command above only reads the results of the series that was run.

## Task 7. Retries, DLQ and breaker

**A check on k3d, 14 December 2026.** With `webhook-sink` turned off and temporary intervals of 2 and 4 seconds, the breaker opened after two errors. The delivery `evt_01a2763f-ffd2-76e4-8860-b14276ab51a7` of merchant `1933016384` moved to `dead` after the third failure and appeared in the API. After the sink was restored, the replay returned 204, and the delivery moved to `delivered` on the second attempt with a 204 response. The breaker closed; the retry settings and the Argo CD synchronization were restored. The first attempt after the replay did not deliver the event; its cause was not preserved in the current record.

## Task 8. Subscription through the API and delivery to the sink

**A check on k3d, 15 December 2026.** A subscription for merchant `1195403018` was created through the API, after which the test sink was temporarily configured with the issued secret. The payment `01a27662-92b7-7332-bb82-434b1ab9f793` got the status `captured`; the delivery `evt_01a27662-92b7-7332-bb82-434b1ab9f793` completed on the first attempt with a 204 response. The sink confirmed one accepted event without duplicates; it checks the signature before accepting. After the check the subscription was disabled, and the original sink configuration and the Argo CD synchronization were restored. Temporarily reconfiguring the sink does not check sending to an external receiver.

## Task 9. Observability

The results of checking metric collection, queue build-up and the overdue alert are kept in [observability.md](observability.md#webhooks).

## Task 11. Smoke and final statuses

On 15 December 2026 the internal smoke test checked a real `captured` payment `01a279eb-5dac-735e-9fb8-fec36ec2e3ed`: a retry with the same key, the balance, the Ledger invariants, the history and the signed event. The full smoke test took 19.4 s; this is not the webhook delay.

Separately, `declined` was checked for payment `01a27a79-2f9a-7f85-8d7a-86890f4303f0` and `voided` for `01a27a78-6044-799c-b97c-f6910e51a1ec`: the bank confirmed the outcomes, the sink accepted the signatures, and the deliveries got `delivered` and HTTP 204 on the first attempt. These payments had no postings and no `processed_payments` records, and `/invariants` passed. For `declined`, a random decline by the bank was used; for `voided`, the velocity counter of the test merchant was temporarily raised. The Redis keys and the sink secrets were deleted, the subscriptions disabled, and the payments and deliveries stayed in the cluster. This is a functional check of the internal sink, not a load measurement.

Later the full smoke test with the overlay passed for all three outcomes (see the summary). If the result is ambiguous, the smoke test keeps the subscription and the secret for a manual check; on success it turns off the test settings.

The ranges are enabled only by a separate overlay, not by the base manifests. It also sets `Antifraud__FailOpenBelowAmount=0`: although the default value of the C# property is zero, `appsettings.json` sets the threshold to 50000 kopecks. The overlay turns off fail-open so that a test payment is not captured without a check when the antifraud service does not answer. In the test environment, suspend the Argo CD synchronization, apply the overlay and wait for all three services to roll out. When finished, be sure to apply the base manifests and resume the synchronization:

```powershell
kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile=true --overwrite
kubectl apply -k deploy/overlays/webhook-smoke
kubectl -n highload rollout status deployment/bank-emulator --timeout=180s
kubectl -n highload rollout status deployment/antifraud --timeout=180s
kubectl -n highload rollout status deployment/payments-api --timeout=180s
```

After building and rolling out the sink image with `SINK_ALLOW_TEST_SECRETS=true`, open separate PowerShell terminals to access the private services:

```powershell
kubectl -n highload port-forward svc/webhook-service 15700:5700
```

```powershell
kubectl -n highload port-forward svc/webhook-sink 15600:5600
```

```powershell
kubectl -n highload port-forward svc/bank-emulator 15300:5300
```

Keep all three port-forwarding sessions running. In a fourth PowerShell terminal, in the repository root, with Traefik available on `localhost:8080`, run:

```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File .\deploy\smoke.ps1 -Webhook
```

The smoke checks the bank's decision, then waits for the Ledger to process up to a snapshot of the offsets of all Kafka partitions and checks that the two final payments have no postings and no `processed_payments` records. This check is limited to the moment of observation and does not prove that `payments.captured` was not published. The integration tests `PaymentStoreTests` separately check that the `declined` and `voided` transitions create exactly one `payments.finalized` event and do not create `payments.captured` in the outbox. The smoke test needs access to Kubernetes, Kafka and the Ledger database. `-Namespace` selects the namespace for all Kubernetes commands; the Kafka and PostgreSQL names can be changed with `-KafkaPod`, `-KafkaBootstrap` and `-PostgresCluster`. The addresses `-BaseUrl`, `-BankUrl`, `-WebhookApiUrl`, `-WebhookSinkUrl` and `-WebhookReceiverUrl`, as well as the port-forwards and the overlay in use, must be pointed separately at the same cluster and namespace: the script does not establish the link between them automatically. If the response to creating a subscription or a payment is ambiguous, the script keeps the corresponding settings and prints the merchant and the payment key for a manual check. After a forced termination the settings are also checked by hand. The payments and history rows stay in the cluster.

The Ledger consumer group is called `ledger` by default; with a different configuration, pass its name through `-LedgerGroup`. It must match the group of the running Ledger.

#### Cleaning up the data of a specific run

Save the merchant and payment IDs from the smoke test output. A successful run disables the subscription and deletes its test secret from the sink's memory; the subscription record with the secret stays in PostgreSQL. After an error or an interruption, first use the ID and the idempotency key to find out the outcome of the payment and the state of its deliveries. Until the outcome or the ownership of the subscription is known, do not delete the settings: a delivery may still be unfinished.

For a **specific confirmed test merchant**, with the sink and API port-forwards available, first inspect the records without printing the secret:

```powershell
$merchant = 1234567890 # replace with the ID from the output of this run
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -d webhooks -c "SELECT merchant_id, enabled, created_at FROM subscriptions WHERE merchant_id = $merchant; SELECT status, count(*) FROM deliveries WHERE merchant_id = $merchant GROUP BY status;"
```

After checking that the payments are finished and no redelivery is needed, disable the subscription with `DELETE /merchants/$merchant/webhook` and delete the sink's test secret with `DELETE /__test__/secrets/$merchant`. Disabling moves unfinished deliveries to `dead`, so do not do it while you are waiting for a delivery. If the subscription is disabled and **has no delivery records at all**, you can delete only its row and secret in PostgreSQL:

```powershell
Invoke-WebRequest "http://localhost:15700/merchants/$merchant/webhook" -Method Delete
Invoke-WebRequest "http://localhost:15600/__test__/secrets/$merchant" -Method Delete
kubectl -n highload exec $p -c postgres -- psql -U postgres -d webhooks -c "DELETE FROM subscriptions s WHERE s.merchant_id = $merchant AND NOT s.enabled AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.merchant_id = s.merchant_id);"
```

If the query deleted 0 rows, first deal with the remaining deliveries separately: `dead` and records waiting for a retry must not be deleted without checking them. `delivered` records are deleted after the retention period, but the deduplication keys are kept. Do not delete payments, postings or history by hand: this would break consistency between the services. Do not run a mass cleanup over a range of merchants.

After the check, bring back the regular configuration:

```powershell
kubectl apply -k deploy/k8s
kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile-
kubectl -n argocd get application highload
pwsh -NoProfile -File deploy/release-guard.ps1 -CheckPods
```

At the end, the full `-Webhook` run reminds you about the restore even on an error and does not change the configuration itself. For another cluster, pass `-Namespace`, `-ArgoNamespace` and `-ArgoApplication` to the smoke test and to the check after the restore. If the check cannot read Kubernetes, the state of the restore is unknown. The reminder does not detect an overlay left behind outside the smoke test.

### External HTTPS receiver

The procedure for task 8 checks network egress from k3d over HTTPS: DNS, the public address check, the TLS certificate and delivery of a signed event through an external tunnel to a controlled local `webhook-sink`.

Results of 18 December: the payment `01a28ab6-3ed2-7132-9c59-8ae737b537af` was delivered on the second attempt (the previous error was `connect`), and the payments `01a28abf-7bd7-774d-a155-077245a25d8d`, `01a28ac0-42ff-78af-88dc-a8dd3346a6ec` and `01a28ac0-fe90-75bc-9e5c-5dd019443e4c` on the first. All got HTTP 204; the sink checked the signatures, and the Ledger and the history were checked. The repeated series used the image `webhook-service:1d35508af43e` and a separate tunnel for each payment. A forbidden address gave the expected 400 and the category `invalid_address` in the log. The test subscriptions were disabled, the tunnels stopped, and Argo CD returned to `Synced / Healthy`.

1. Open port-forwards for `webhook-service` on `15700` and `webhook-sink` on `15600`, as shown above. This mode does not need the overlay, an Argo CD change or a port-forward to the bank. Traefik must be available on `localhost:8080`.
2. In a separate terminal, start the local filtering proxy: `cd src/webhook-service; go run ./cmd/webhook-tunnel-proxy -listen 127.0.0.1:15601 -upstream http://127.0.0.1:15600`. The ports can be changed with flags; both addresses must use a numeric loopback IP and an explicit port. The proxy lets through only `POST /webhook`. Bring up a temporary HTTPS tunnel to it: `cloudflared tunnel --url http://localhost:15601`. The tunnel is meant for test data only. Do not point it straight at the sink's port: the sink's service APIs are not protected for public access. You need an address with a public IPv4 and a valid certificate; the result is `https://<external-host>/webhook`.
3. Run the smoke test with this address:
   ```powershell
   pwsh -NoProfile -ExecutionPolicy Bypass -File .\deploy\smoke.ps1 -WebhookCaptured -WebhookReceiverUrl "https://<external-host>/webhook"
   ```
4. The smoke test creates one subscription, registers its secret in the sink and checks the signed `captured` event, the balance, the Ledger invariants and the history. The HTTPS check does not confirm the `declined` and `voided` scenarios: for those, run the full `-Webhook` with the overlay prepared as above. If the bank randomly declines a payment, the smoke test checks the `declined` webhook and repeats the payment up to three times. On success it disables the subscription and deletes the secret; if the result is ambiguous, it keeps them for a manual check. Close the tunnel and the port-forwards after the run. If the connection does not go through, check the public IPv4 and the network policy of the cluster.

Before creating an external HTTPS subscription, the smoke test waits for a limited time for the name to resolve to IPv4 both locally and from the given `-KafkaPod` in `-Namespace` (30 seconds by default, `-WebhookDnsSeconds`). The check in the Pod needs `timeout` and `getent`. The error says which side failed to resolve the name; this is a preliminary diagnosis, not a replacement for the DNS check in webhook-service before connecting. The internal sink does not go through this check. Only a successful delivery confirms external HTTPS.

On the first run, save the `status`, `attempts`, `last_error` and `last_http_status` of the created delivery and look at the webhook-service metrics in Prometheus. A successful smoke test confirms delivery of that specific event; on an error, the classes `dns`, `connect` and `timeout` help to narrow down the cause. Leave both the secret and the receiver URL out of the report.

## Task 12. Failure drills and preliminary load

Preliminary load runs compared a running and a stopped webhook-service at 3 payments/s, and also an ordinary flow with a hanging receiver added. Three pairs of one-minute runs were made for each profile, plus a separate synthetic measurement of the queue with a backlog of 100,000 records on PostgreSQL. The conditions, results and limitations are in the [report](load-testing.md#webhooks-preliminary-load-checks-15-december-2026). This does not confirm the full load criterion of the stage or the five-minute profile from the backlog on k3d.

**Functional drills on k3d, 15 December 2026.** Local repository version `766b213dff3f`, images of `webhook-service` and `webhook-sink` `f1ea3c8fcdea`, Kafka 4.3.2. A separate subscription was created through the API for each series; the sink checked the signature with the issued secret. The ordinary Payments API and Kafka were used, not direct publishing of test events.

- **The receiver is unavailable for five minutes.** Three `captured` payments were created for merchant `1559081677` with the sink stopped. After five minutes all three deliveries were still `pending`, with 3, 2 and 2 connection errors. After the sink was restored, all were delivered with HTTP 204; the final numbers of attempts were 4, 3 and 3. The sink confirmed three signed events, one per payment. To register a new test secret in the sink after its restart, webhook-service was briefly scaled to zero before the sink was restored; then the service and the Argo CD synchronization were restored. The retry schedule was not changed. The API connection was dropped by the restart, so the test subscription had to be disabled separately; it was verified to be inactive.
- **A sudden stop of webhook-service.** The Pod was forcibly deleted with `--force --grace-period=0` during a flow of payments of merchant `1824296784`; of 20 payments, 19 began after the deletion request. A new pod with a different UID became ready. All 20 `captured` payments had one `delivered` record each and a corresponding signed event in the sink; `/invariants` returned success. This checks a forced pod deletion and does not confirm a specific moment of SIGKILL between the write and the commit.
- **Failure of one Kafka broker.** With the cluster ready and no under-replicated partitions, the pod `kafka-broker-0` was forcibly deleted; the other two brokers kept running. Of 20 payments of merchant `1609144645`, 19 began after the deletion and before the new broker pod was ready. All 20 `captured` payments had one `delivered` delivery each and a signed event; `/invariants` returned success. After recovery all three brokers were ready, and the command that checks for under-replicated partitions printed no entries. This is a failure of one broker, not total unavailability of Kafka and not proof of a leader failure for every partition.

In all three series the sink showed zero duplicates. So it was checked that every accepted `Webhook-Id` matches its payment, but this drill does not confirm the behavior of one and the same ID when a duplicate is actually received. After the series the three test subscriptions were disabled, the test secrets deleted, and Argo CD was `Synced` / `Healthy`. All 43 test payments and 43 delivered records remain in the cluster. The checks are small and functional: they do not replace the load matrix or a measurement of the global lock.

For a repeated reconciliation in this cluster, find the primary and query the final statuses:

```powershell
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -d webhooks -c "SELECT merchant_id, status, count(*) FROM deliveries WHERE merchant_id IN (1559081677,1824296784,1609144645) GROUP BY merchant_id,status ORDER BY merchant_id,status;"
kubectl -n highload exec $p -c postgres -- psql -U postgres -d payments -c "SELECT merchant_id, status, count(*) FROM payments WHERE merchant_id IN (1559081677,1824296784,1609144645) GROUP BY merchant_id,status ORDER BY merchant_id,status;"
```
