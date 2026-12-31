# History.Service: payment history, backfill and reconciliation

**English** | [Русский](history-service.ru.md)

Stage 5. The functional scope is ready; higher-load testing is still pending. The service reads `payments.captured` and `payments.finalized` in its own `history` group and writes the payment history to MongoDB. How to run it: [docs/running.md](running.md), step 5; what was done and measured at this stage: [stage-5.md](stage-5.md).

## API

A merchant's history is available directly from History.Service through `GET /merchants/{merchantId}/payments`. The service stores the final statuses `captured`, `declined` and `voided`. The `created` and `authorized` filters give an empty page. Records appear after a Kafka event has been processed, so a recently finished payment may appear with a delay.

The query parameters are `from` (inclusive), `to` (exclusive), `status`, `limit` from 1 to 100 (50 by default) and `cursor`. The results are sorted by creation time and ID, newest first. For the next page, pass the `nextCursor` from the previous response with the same filters. The last page contains `nextCursor: null`.

```powershell
Invoke-RestMethod 'http://localhost:5500/merchants/42/payments?status=captured&limit=2'
Invoke-RestMethod 'http://localhost:5500/merchants/42/payments?from=2026-01-01T00:00:00Z&to=2027-01-01T00:00:00Z&limit=2'
```

Example response:

```json
{
  "items": [
    { "id": "0193a0a0-0000-7000-8000-000000000001", "merchantId": 42, "amount": 150000, "currency": "RUB", "fee": 3000, "status": "captured", "createdAt": "2026-01-01T12:00:00Z" }
  ],
  "nextCursor": null
}
```

Invalid parameters return HTTP 400, and an unavailable MongoDB returns HTTP 503. The service and its tests can be checked with `dotnet run --project src/History.Service` and `dotnet test --project tests/History.Service.Tests`. The tests require Docker to be running.

A setting out of range stops the service at the start:

| Setting | Default | Allowed |
|---|---|---|
| `History:Database` | `history` | not empty |
| `Consumer:GroupId` | `history` | not empty |
| `Consumer:BatchSize` | 500 | 1 or more |
| `Consumer:MaxBatchDelayMs` | 50 | 1 to 1000; with 0 every message would be a write of its own |
| `Consumer:RetryDelayMs` | 1000 | 100 to 60000; a shorter pause would be a hot loop while MongoDB refuses writes |

## Restoring the history (`--backfill`)

If the MongoDB data is lost, the history can be restored from PostgreSQL by a separate run of History.Service with the `--backfill` argument. For a local run, set the environment variables `ConnectionStrings__Payments` and `ConnectionStrings__History`, then run:

```powershell
dotnet run --project src/History.Service -- --backfill
```

`History__Database` sets the MongoDB database, `history` by default; an empty value is an error, here and in `--verify`. The command reads finalized payments in batches of 500 from a consistent PostgreSQL snapshot and writes the documents by ID with an upsert. Running it again after an error is safe and starts reading from the beginning. The existing Kafka consumer can work at the same time: for a finalized payment, the event and the PostgreSQL row contain the same data.

The snapshot includes payments that have a final status at the moment it is taken. Payments that finish later are handled by the Kafka consumer. If the consumer was down for longer than the event retention, start it, wait until recovery has finished the stuck payments, and run the backfill again. PostgreSQL holds the transaction snapshot for the duration of the backfill, so its length and the load on the database have to be considered for a large volume.

In the Kubernetes cluster, first wait until a History.Service image with `--backfill` support has been published and rolled out. Then create a one-off Job with the image of the current Deployment. In PowerShell:

```powershell
$image = kubectl -n highload get deployment history-service -o jsonpath='{.spec.template.spec.containers[0].image}'
$job = kubectl set image --local -f deploy/history-backfill.yaml "history-backfill=$image" -o yaml | kubectl create -f - -o jsonpath='{.metadata.name}'
kubectl -n highload get job $job
```

The `$job` variable holds the name of the created job. Its state and log can be viewed with:

```powershell
kubectl -n highload describe job $job
kubectl -n highload logs "job/$job"
```

The Job reads PostgreSQL through `pg-rw` with the credentials from the existing Secret `pg-app` and writes to MongoDB. The policies `history-backfill-egress` and `history-backfill-to-postgres`, together with the MongoDB policy, allow the necessary connections. If the Job ended with an error, check its log and create a new one after removing the cause. A finished job (successful or not) is deleted automatically after 7 days together with its Pod and log (`ttlSecondsAfterFinished`), so read the result before then.

## Reconciling the history (`--verify`)

`--verify` compares every finalized PostgreSQL payment with its MongoDB document, in both directions and field by field (`merchantId`, `amount`, `fee`, `currency`, `status`, `createdAt`, `finalizedAt`, to the millisecond). It reads from a single PostgreSQL snapshot, like the backfill, and writes nothing. If a payment has no document, the verifier waits up to `History__VerifySettleSeconds` (30 seconds by default, from 0 to 3600; any other value is an error at the start) for the consumer to write it, and counts it as lost only if there is still no document after the wait. The snapshot is closed before the wait, so that PostgreSQL can clean up old row versions; documents written during the wait may therefore be missing from the `documents walked in MongoDB` count. A document without a row in the snapshot is checked once more outside the snapshot: a payment that became final after the snapshot began is not an error, while a payment that does not exist in PostgreSQL or is not final is an "orphan". The exit code is 1 if there are lost, altered or extra documents:

```powershell
dotnet run --project src/History.Service -- --verify
```

In the cluster, after an image with `--verify` support has been rolled out, it is a one-off Job with the same image as the Deployment; it carries the label of the backfill job, so the same network policies apply:

```powershell
$image = kubectl -n highload get deployment history-service -o jsonpath='{.spec.template.spec.containers[0].image}'
$job = kubectl set image --local -f deploy/history-verify.yaml "history-verify=$image" -o yaml | kubectl create -f - -o jsonpath='{.metadata.name}'
kubectl -n highload wait --for=condition=complete "job/$job" --timeout=900s
kubectl -n highload logs "job/$job"
```

The retention period is the same as for the backfill: the Job, the Pod and the log are deleted 7 days after completion. A mismatch in the fields cannot be explained by lag: a document is written once, in full, from the event and is not updated. Lost documents are restored by `--backfill`. For altered and orphaned documents, first find out from the log where the document came from, and only then fix them.
