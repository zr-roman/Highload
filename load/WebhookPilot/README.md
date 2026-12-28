# WebhookPilot: a preliminary comparison of webhooks

**English** | [Русский](README.ru.md)

Two scenarios run a low, fixed request rate (an open model) on k3d and save local results in `load/reports/`. They compare the payment response time and check that the test sink accepted the signed notifications. These are preliminary measurements on one laptop; they do not replace the load profile from [backlog task 14](../../docs/backlog.md#14-the-webhook-queue-lock-and-a-hot-receiver).

**The scenarios change a running test cluster.** Before starting, check with `kubectl config current-context` that you are connected to the right k3d cluster. They create real test payments, subscriptions and deliveries; the records stay in the databases. `hot.ps1` starts a temporary hanging sink, changes the list of address exceptions and disables the sink's subscription after every hot run: the pending hot deliveries move to `dead` with the reason `subscription_disabled` and stay in the DLQ. `overhead.ps1` stops webhook-service for half of the runs: events wait in Kafka and are processed after it is started. Both scenarios temporarily suspend Argo CD synchronization and then try to restore the original state. Do not use them in a cluster with real merchants or together with other tests.

You need Windows, PowerShell 7, `kubectl`, `k6`, Traefik available on `localhost:8080`, ready k3d services and a test sink with `SINK_ALLOW_TEST_SECRETS=true`. The scenarios expect one webhook-service replica, an empty active queue and Argo CD in `Synced / Healthy`; drive C: must have at least 7 GiB of free space. Before running, check separately that there is an up-to-date backup and free space on the disk where Docker keeps its data. The scenarios do not run a backup and do not confirm that it can be restored.

From the repository root:

```powershell
cd E:\Projects\Highload
pwsh -NoProfile -ExecutionPolicy Bypass -File load/WebhookPilot/overhead.ps1
pwsh -NoProfile -ExecutionPolicy Bypass -File load/WebhookPilot/hot.ps1
```

By default each scenario runs three pairs of one-minute runs with alternating order. `overhead.ps1` compares 3 payments/s with webhook-service running and stopped. `hot.ps1` compares an ordinary flow of 3 payments/s with the same flow plus 1 payment/s to a hanging receiver; the total flow is larger in the second case. For a short technical check of `hot.ps1` only, you can temporarily set `$env:PILOT_REPEATS='1'` and `$env:PILOT_DURATION='5s'` and then remove these variables. A short run does not count as a load result.

The scenarios do not measure the generator's CPU, continuous changes in the number of replicas or the p99 of the advisory lock wait. If k6 dropped iterations, or there are errors, 202/429 responses, undelivered events or overloaded resources, this must be taken into account in the assessment; the results do not become conclusive just because the script finished successfully. The reports give the p99 of the payment response time, the delivery states, snapshots of the number of replicas before and after the run, and a reconciliation of the IDs accepted by the sink. The metrics are saved as JSON, with the k6 logs next to them. Secrets are not written to the reports.

In the hot profile `hot.ps1` also records the change in the request counter of the test sink: a value above zero confirms that at least one signed request reached the handler in `hang` mode. If the value is zero, the scenario reports an error and does not consider the run confirmed. In the series of 15 December this counter was not saved, so its results have the limitation stated in the report.

On a normal finish the scenarios disable the subscriptions they created and delete their temporary secrets. On an error they keep ordinary subscriptions that have not been reconciled, so as not to move pending deliveries to the DLQ; check the warnings and the state of the queue, and finish the processing by hand if necessary. If PowerShell is terminated by force, the `finally` block may not run: check the replicas of `webhook-service`, the annotation `argocd.argoproj.io/skip-reconcile`, its `WEBHOOK_DELIVERY_URLS`, the presence of `webhook-pilot-hot` resources, the test subscriptions and the secrets. Restore them according to the actual state and the original manifest; do not delete unfinished deliveries blindly.

For the separate synthetic queue experiment, create a **disposable** PostgreSQL database and set the connection string through `WEBHOOK_LOAD_DATABASE_URL`. The test creates and deletes its own schemas with data, including 100,000 records:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:WEBHOOK_LOAD_DATABASE_URL = '<connection string of the disposable database>'
go test -tags=webhook_load ./internal/delivery -run '^Test_Queue_Storage_Experiment$' -count=1 -v -timeout=6m
Remove-Item Env:WEBHOOK_LOAD_DATABASE_URL
```

To repeat `EXPLAIN ANALYZE` on the same disposable PostgreSQL, use `WEBHOOK_TEST_DATABASE_URL`:

```powershell
$env:WEBHOOK_TEST_DATABASE_URL = '<connection string of the disposable database>'
go test ./internal/delivery -run '^TestClaimPlanWithHundredThousandBlockedDeliveries$' -count=3 -v -timeout=5m
Remove-Item Env:WEBHOOK_TEST_DATABASE_URL
```

This checks the storage operations without the Payments API, Kafka and HTTP. The results of the 15 December series and its limitations are in the [report](../../docs/load-testing.md#webhooks-preliminary-load-checks-15-december-2026).
