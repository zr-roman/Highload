# Webhook Service

**English** | [Русский](README.ru.md)

The notification service from [stage 6](../../docs/stage-6.md). At startup it applies the PostgreSQL migrations and reads final events from Kafka. The delivery workers send signed webhooks to public addresses and to explicitly allowed test exceptions. `/healthz` checks the HTTP process, and `/readyz` checks the connection to PostgreSQL, the availability of at least one Kafka broker and that the consumer loop has been working in the last 30 seconds. The check is limited to 1.5 seconds; an idle consumer updates its mark every three seconds. This does not check partition assignment, lag or actual delivery: those must be monitored separately. While the consumer processes a large batch, the readiness check may fail temporarily.

When `/readyz` is deployed for the first time, first publish and roll out an image that contains this endpoint, then apply the updated readiness manifest. With GitOps you can instead suspend the automatic Argo CD synchronization until the image is published and CI has committed the new tag, and then synchronize the image and the probe together. If Argo CD applies the manifest automatically before the image is published, the old image will answer the probe with 404 and the new pod will become NotReady. The startup and liveness probes stay on `/healthz`: a readiness error by itself does not restart the container. However, the existing consumer terminates the service on an error reading Kafka or writing to PostgreSQL, after which Kubernetes may restart it.

A separate [webhook-sink test receiver](cmd/webhook-sink/README.md) is used to test delivery.

The `WEBHOOK_ADDR` variable sets the listening address in the `host:port` format, `:5700` by default. An empty value, an invalid address or a port outside 1–65535 ends the startup with an error. `WEBHOOK_DATABASE_URL` is required; the password can be passed through the standard PostgreSQL variable `PGPASSWORD`. Do not write real passwords into the repository. If the database is unavailable or a migration fails, the process exits; Kubernetes restarts it. On SIGTERM or Ctrl+C the service stops accepting requests and gives the requests in progress up to 10 seconds to finish.

Prometheus metrics are available on a separate `WEBHOOK_METRICS_ADDR` (`:5701` by default) at `/metrics`. In k3d they are collected by a PodMonitor; the administrative API is not available through the metrics port. The queue values are taken from PostgreSQL at collection time, so check `webhook_queue_scrape_success` as well. The metrics, alerts and limitations are described in [observability](../../docs/observability.md#webhooks).

The subscription API, the DLQ and the metrics use a common PostgreSQL pool per replica, separate from the deliverer's pool. Its limit is set by `WEBHOOK_API_DB_MAX_CONNS` (4 by default, range 1–32). Waiting for a connection and an API query are limited to five seconds, and metric collection to two. If there are not enough connections, the API and the metrics may compete; on a collection error `webhook_queue_scrape_success` is 0. When configuring, take into account both pools, the other services and the number of replicas.

### PostgreSQL connection budget per replica

| Consumer | Connections (maximum) | Where the limit comes from |
|---|---|---|
| Deliverer | `min(WEBHOOK_DELIVERY_WORKERS, 16)`, 4 by default; can be set explicitly up to the number of workers (at most 128) | `WEBHOOK_DELIVERY_DB_MAX_CONNS` |
| Inbox (Kafka) | 4 | set in the code |
| Subscription API, DLQ and metrics | 4 by default, 1–32 | `WEBHOOK_API_DB_MAX_CONNS` |
| Cleanup of `delivered` | 1 | set in the code |
| Migrations at startup | 1, only during startup | — |

With the default settings this is at most 13 permanent connections per replica (4 + 4 + 4 + 1) and one more at startup. With every limit at its maximum, the sum is 128 + 4 + 32 + 1 = 165, more than the 150 connections PostgreSQL allows in the k3d cluster. Multiply by the number of replicas and compare with the `max_connections` of the PostgreSQL cluster minus the connections of the other services and a reserve for administration. Connections are opened lazily, so the actual number is usually lower.

`delivered` deliveries older than `WEBHOOK_DELIVERED_RETENTION` (`720h` by default, at least `24h` after the last change) are cleaned up in batches. The interval is set by `WEBHOOK_CLEANUP_INTERVAL` (`1h` by default, at least `1m`) and the batch size by `WEBHOOK_CLEANUP_BATCH_SIZE` (500 by default, from 1 to 10000). After an error the next attempt is made after the interval; cleanup by several replicas is coordinated by the queue lock. The keys of deleted deliveries are kept in `webhook_delivery_tombstones` so that a repeated Kafka event does not create a new delivery. They and the `dead` records are kept forever for now. The migration adds an index and may briefly block writes while building it.

`WEBHOOK_KAFKA_BROKERS` is a comma-separated list of broker addresses, `localhost:9092` by default; k3d uses `kafka-kafka-bootstrap:9092`. The `webhooks` group reads both final-event topics from the earliest available offset on the first start. Deliveries are created only for enabled subscriptions that existed at the time of the final event. The offset is committed after the write, and rereading an event does not create a second delivery. An invalid event is skipped with a warning and the metric `webhook_inbox_invalid_events_total`; the event body is not written to the log, and there is no separate table of rejected events. If the offset commit failed, the event will be read again, so the metric counts attempts rather than unique messages. An error of PostgreSQL or of the Kafka commit stops processing without a successful commit, and the message is read again after a restart. Kafka in the cluster keeps events for a limited time, so long downtime may lead to the loss of unread events.

The consumer reuses a PostgreSQL pool (up to four connections) and processes up to 100 available messages per pass, without waiting for the batch to fill. Suitable deliveries are saved with one INSERT in a transaction; after it completes successfully, the offsets of all processed partitions are committed. On a database error the offsets of the batch are not committed; on a commit error, deliveries already written are not duplicated when read again. Estimating the throughput in the cluster and whether an hour of retention is enough requires a separate load run.

To compare writing one by one with writing in batches, you can run the following measurement on a **separate test database**: it creates and deletes test subscriptions and deliveries.

```powershell
$env:WEBHOOK_BENCH_DATABASE_URL = 'postgres://postgres:password@localhost:5433/webhooks?sslmode=disable'
go test ./internal/inbox -run '^$' -bench '^BenchmarkInboxStore$' -benchtime=1x -count=3 -timeout=4m
```

On 15 December 2026, on an i5-8250U laptop with PostgreSQL 17 in a separate Docker container, a single run of 1000 events gave about 49 events/s when writing one at a time and 2194 events/s with a batch of 100. This compares only the write operations, without Kafka and HTTP delivery; the results of one run do not confirm the throughput of k3d under a working load.

HTTPS with certificate verification is mandatory for receivers. `WEBHOOK_DELIVERY_URLS` holds exact trusted exceptions for the test environment, including HTTP and private addresses; in k3d it contains `http://webhook-sink:5600/webhook`. Only the administrator sets exceptions. For other URLs, all DNS addresses are checked for being public, with a repeated check at connection time, and the connection goes straight to the checked IP; redirects are forbidden. The network policy of the cluster allows public IPv4 addresses; outgoing IPv6 is not configured there. A 2xx response counts as success; retryable errors are retried on schedule, and with the default schedule a delivery goes to `dead` after the eighth failure. A 410 response disables the subscription, and the merchant's other `pending` and `in_flight` deliveries move to `dead` with the reason `subscription_disabled`; a DELETE of the subscription works the same way. If the subscription address changed before the 410 was processed, the delivery returns to the queue at once for the new address with the same `Webhook-Id`, and the subscription stays enabled. A request already sent when the subscription was disabled may reach the receiver, but a stale response will not overwrite `dead`. Delivery is at least once, so the receiver must drop duplicates by `Webhook-Id`.

Before rolling out the version with mandatory HTTPS, check all enabled and disabled subscriptions with HTTP that are not allowed by exact exceptions. Move real addresses to HTTPS before starting the new version. Once the check is enabled, a delivery attempt to such an address goes to `dead` with the reason `invalid_address`; after the address is fixed, it can be returned through replay. Disabled subscriptions also need to be fixed before they are enabled again. Below is a check for the current standard exception of the cluster; with other exceptions, compare the records with the actual `WEBHOOK_DELIVERY_URLS`:

```powershell
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -d webhooks -c "SELECT enabled, count(*) FROM subscriptions WHERE lower(url) LIKE 'http://%' AND url <> 'http://webhook-sink:5600/webhook' GROUP BY enabled;"
```

Do not publish subscription addresses: they may contain tokens. Checking an external HTTPS receiver from k3d is done separately on a controlled address; a successful local TLS test does not confirm network egress from the cluster. The temporary tunnel is meant for test data only. The local proxy can be started from `src/webhook-service` with `go run ./cmd/webhook-tunnel-proxy -listen 127.0.0.1:15601 -upstream http://127.0.0.1:15600`. Both addresses must use numeric loopback IPs and explicit ports; other ports can be set with flags. The full procedure is in the [stage 6 reports](../../docs/stage-6-exercises.md#external-https-receiver).

The internal subscription API: `PUT /merchants/{id}/webhook` with the body `{"url":"..."}`, and `GET` and `DELETE` on the same path. Errors of the subscription API and the DLQ are returned with `Content-Type: application/json` and the body `{"error":"description"}`; the HTTP status shows the type of error. Creation returns the secret once; updating the URL and re-enabling keep the existing secret and do not show it. `DELETE` disables the subscription but does not delete the secret or the accumulated deliveries. The API has no authentication and is intended only for a private test environment. The secret is stored in plain text in PostgreSQL; a production deployment needs encryption with a KMS.

The parameters: `WEBHOOK_RETRY_INTERVALS` (a list of durations, `1s,5s,30s,2m,10m,1h,6h` by default), `WEBHOOK_RETRY_JITTER` (a fraction, `0.2` by default), `WEBHOOK_RETRY_AFTER_MAX` (`1h` by default), `WEBHOOK_BREAKER_THRESHOLD` (`3` by default) and `WEBHOOK_BREAKER_PAUSE` (`1m` by default). The errors `blocked_address` and `invalid_address` move a delivery to `dead` at once; DNS resolution and connection errors are retried. If the address has already been changed, an error of the old address returns the delivery to the queue of the new one. After the cause is removed, a delivery can be returned from `dead` by hand. The breaker is shared per URL and stored in PostgreSQL. To view the DLQ use `GET /merchants/{id}/webhook-deliveries?status=dead` (up to 100 records), and to return a delivery, `POST /merchants/{id}/webhook-deliveries/{deliveryId}/replay`. The API is available only inside the test environment and has no authentication. Requeueing keeps the event ID and does not reset an open breaker. For a disabled subscription replay returns a 409; the subscription must be enabled first.

The number of workers is set by `WEBHOOK_DELIVERY_WORKERS` (4 by default, from 1 to 128), the lease by `WEBHOOK_DELIVERY_LEASE` (30s, from 15s to 24h), and the number of simultaneous requests to one URL by `WEBHOOK_DELIVERY_PER_URL` (1, from 1 to 128). The per-URL limit is shared by the replicas; the number of workers is set per replica. Raising the limit may change the order in which events are delivered. The maximum number of connections in the deliverer's pool per replica is set by `WEBHOOK_DELIVERY_DB_MAX_CONNS` (from 1 to the number of workers); by default it is the smaller of the number of workers and 16. Connections are created as needed. If there are more workers than connections, the workers wait for a free one; enlarging the pool does not remove the global queue lock. When configuring, take into account the number of replicas, the other pools and the services: in the k3d cluster PostgreSQL is limited to 150 connections. On a regular stop, requests in progress and saving their result get up to 10 seconds; after a forced stop, a repeated delivery once the lease expires is still possible. Claiming a job is limited to 5 seconds in total, including the wait for the queue lock and the commit; the lease starts after the lock is taken.

`last_error` keeps a safe class of the last failed attempt: `timeout`, `dns`, `connect`, `blocked_address`, `invalid_address`, `http_3xx`, `http_4xx`, `http_5xx`, `http_other`, `network`, `canceled` or `unknown`. The reason `subscription_disabled` means that an unfinished delivery was moved to `dead` when the subscription was disabled. The exception text, the URL, the secret and the receiver's response are not written there; the exact HTTP code of the last attempt is stored separately in `last_http_status`. A code outside 100–599 (Go accepts any three-digit code) is saved as `NULL` with the class `http_other`, and the code itself goes to the log; the attempt counts as failed. After a successful delivery the last error class is kept for diagnostics, and a replay clears it together with the attempt counter; it is not a full history of errors. Old records with `delivery failed` are not recalculated automatically.

External receivers are allowed only HTTPS on port 443; exact `WEBHOOK_DELIVERY_URLS` exceptions may use another port. Before deployment, check existing subscriptions with other ports: after the change their new attempts will be rejected as `invalid_address` and moved to `dead`. Move them to 443, or configure an exact trusted exception and a matching network policy in advance. All DNS addresses are checked, then IPv4 addresses are tried first and IPv6 after them; external IPv6 is not configured in the current cluster, so delivery to an IPv6-only receiver is not supported.

The schema is in `internal/database/schema.sql` and subsequent versioned migrations. `deliveries.body` stores the original bytes of the request; the pair `(payment_id, type)` is unique. Migrations run in order within a transaction, are recorded in `webhook_schema_migrations` and are protected by an advisory lock when replicas start simultaneously. If PostgreSQL is not available yet at startup (a refused connection, a DNS error, a timeout or the response `57P03`, "the database is starting up"), the service retries with a delay of 1, 2, 4, 8, then 10 s each. The whole loop including the attempts is limited by `WEBHOOK_STARTUP_DB_WAIT` (60s by default, from 0s to 2m; `0s` means exit after the first error). Only explicitly recognized transient errors are retried; everything else, including TLS and certificate errors, any other server response (a wrong password `28P01`, a missing database `3D000` and so on) and an error of the migration itself, stops the service at once. The `startupProbe` in the manifest (150 s) must stay longer than this setting; change them together. Version 3 replaces the global queue indexes with per-merchant indexes; building the indexes inside the migration may temporarily delay writes.

Starting with version 6, migrations explicitly state `minCompatibleVersion`: the minimum version of the application with which the new schema and the service behavior are compatible. An old service of version 6 or later can start with a schema that is ahead of it only if every new migration has a permitting declaration. Gaps in the history and missing or incompatible declarations stop the startup. When adding a migration, check the compatibility not only of the SQL but also of the behavior of versions running at the same time, including reprocessing of events; incompatible changes require a staged rollout. The metadata does not check compatibility automatically.

Images of version 5 and older cannot read these declarations and still will not start after migration 6 has been applied. On its first rollout, old replicas that are already running can serve requests, but their restart or a rollback to the old image is not guaranteed; plan the recovery through an image of version 6 or later. The subscription secret is stored in plain text for the test environment; a production deployment needs secure key storage.

The job select first excludes busy and suspended URLs, then looks for at most one pending and one expired job for each suitable subscription. The indexes include the merchant and the job time. The short transaction is still serialized by the global advisory lock; its cost depends on the number of subscriptions and requires a separate measurement with a large number of merchants.

For a local run, first create the `webhooks` database in PostgreSQL on `localhost:5433` and set `PGPASSWORD` if the chosen user needs a password. The script `db/create-databases.sql` is intended for the initial creation of the databases, not for running again over existing ones.

Running from the repository root in PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:WEBHOOK_DATABASE_URL = "postgres://postgres@localhost:5433/webhooks?sslmode=disable&connect_timeout=3"
go run .
```

In another PowerShell window:

```powershell
Invoke-WebRequest http://localhost:5700/healthz
```

Building and running the image locally from the repository root:

```powershell
cd E:\Projects\Highload
docker build -f src/webhook-service/Dockerfile -t webhook-service:dev .
docker run --rm -p 5700:5700 -e WEBHOOK_DATABASE_URL="postgres://postgres@host.docker.internal:5433/webhooks?sslmode=disable&connect_timeout=3" -e PGPASSWORD webhook-service:dev
```

In another PowerShell window:

```powershell
Invoke-WebRequest http://localhost:5700/healthz
```

The container runs without root. Backend CI builds the image `ghcr.io/zr-roman/webhook-service`, checks it with Trivy, and publishes it, signs it and attaches an SBOM after the backend checks succeed. The tag is updated in `deploy/k8s/kustomization.yaml` by a separate CI commit.

A Deployment and an internal Service were added for Kubernetes. After the image has been published, the manifests pushed to Git and Argo CD synchronized, check in PowerShell:

```powershell
kubectl -n argocd get application highload
kubectl -n highload rollout status deployment/webhook-service --timeout=180s
kubectl -n highload get pods -l app.kubernetes.io/name=webhook-service
kubectl -n highload port-forward service/webhook-service 15700:5700
```

Leave the port-forward running and in another window run:

```powershell
Invoke-WebRequest http://localhost:15700/healthz
```

The expected result is `200 OK` with the body `ok`. Outgoing connections to PostgreSQL, the Kafka brokers, the webhook-sink test receiver and public IPv4 receivers are allowed; incoming connections to the API (port 5700) are closed, so use `kubectl port-forward` to check it; Prometheus can read the metrics on port 5701. The API route through Traefik has not been added yet.

A full test run requires a separate test PostgreSQL database and an isolated Kafka broker. Locally, without `WEBHOOK_TEST_KAFKA_BROKER`, the Kafka tests are skipped, as `go test -v` reports; when `CI` is set, a missing `WEBHOOK_TEST_DATABASE_URL` or `WEBHOOK_TEST_KAFKA_BROKER` fails the corresponding integration tests. Backend CI additionally requires both variables, prints a detailed log and fails the check on any `SKIP` or if the mandatory integration tests are missing. The load experiment is excluded from an ordinary run and is enabled with the separate `webhook_load` tag. Do not use the broker of the running platform for tests: the tests create messages and consumer groups. For PostgreSQL, for example, in PowerShell:

```powershell
docker run -d --rm --name webhook-postgres-test -e POSTGRES_USER=webhook_test -e POSTGRES_PASSWORD=webhook_test -e POSTGRES_DB=webhooks_test -p 127.0.0.1:15443:5432 postgres:17-alpine
docker exec webhook-postgres-test pg_isready -h 127.0.0.1 -U webhook_test -d webhooks_test
```

When `pg_isready` reports `accepting connections`, run the tests:

```powershell
$env:WEBHOOK_TEST_DATABASE_URL = "postgres://webhook_test:webhook_test@127.0.0.1:15443/webhooks_test?sslmode=disable"
cd E:\Projects\Highload\src\webhook-service
go test ./...
go vet ./...
docker stop webhook-postgres-test
Remove-Item Env:WEBHOOK_TEST_DATABASE_URL
```

Backend CI additionally runs `go test -race ./...` on Linux and takes the result into account in the final `Backend checks`.
The integration test creates and deletes only its own unique schema in the given database; if `WEBHOOK_TEST_DATABASE_URL` is missing, it fails instead of being skipped. Backend CI uses a separate temporary PostgreSQL container.
