# Payment recovery drill

**English** | [Русский](README.ru.md)

`load/recovery-drill.ps1` checks that a payment goes to manual review after five recovery errors and can be returned to processing. The script is intended only for the isolated test cluster `k3d-highload`. It does not restart the bank emulator.

The drill creates a **synthetic record directly in PostgreSQL** rather than sending an authorization request. Before creating the record and before returning it to processing, it checks that the bank returns HTTP 404 for the random ID: there is no decision and no hold for it. After the fault is removed, ordinary recovery must assign the status `voided` (a timeout reversal) and send a void to the bank. The record and the final-status event stay in the cluster; real data or production is not suitable for this scenario.

## Requirements

- PowerShell 7, `kubectl`, access to the `k3d-highload` cluster, to PostgreSQL through `kubectl exec`, and to Prometheus and the bank emulator through `port-forward`.
- A Payments API image with `Recovery:DrillPaymentId` support is deployed in the cluster. Source changes by themselves do not update running pods: the image has to be built, published and deployed before the run.
- Argo CD must show `Synced` and `Healthy`, and the Payments API must be ready. Before the run, the annotation `argocd.argoproj.io/skip-reconcile` and the variables `ASPNETCORE_ENVIRONMENT`, `DOTNET_ENVIRONMENT` and `Recovery__DrillPaymentId` in the Payments API Deployment must be absent.
- There are no other drills or load runs; the queue has no payments with recovery errors or under manual review. The manual review metric is zero, and the `PaymentsRecoveryManualReview` rule is loaded and not active. The drill may trigger a critical alert and external notifications.
- You need permissions to create the ConfigMap `recovery-drill-lock`, change the Deployment and the annotation of the Argo CD application, read Prometheus and create a record in the database. The lock prevents this script from running twice at once, but other drill tools do not know about it.

Run it from the repository root. The preflight check opens temporary connections and creates a local report but does not change the cluster and does not create a payment:

```powershell
cd E:\Projects\Highload
pwsh -File load/recovery-drill.ps1 -Preflight
```

The full drill takes at least several minutes: the real retry intervals are 30, 60, 120 and 240 seconds, plus the time to wait for the next pass and the alert.

```powershell
cd E:\Projects\Highload
pwsh -File load/recovery-drill.ps1
```

The script writes a report and connection logs to `load/reports/recovery-drill-<time>-<ID>/`. If a check fails, it exits with a non-zero code; the error text and the payment ID will be in the report.

## How it works

The script suspends reconciliation of the Argo CD application and temporarily gives the Payments API Deployment the `RecoveryDrill` environment and `Recovery__DrillPaymentId`. The pods go through a normal rollout. The tool creates the payment only after all the old pods are gone: an old pod does not have the simulated failure and would recover the payment as an ordinary one. The exception is thrown only when recovering the payment with the given UUID; in other environments the UUID is cleared when the application is configured, and by default it is not set. The tool waits for the fifth error, the `manual_review` mark and the alert. Then it turns the fault off, waits for the rollout and checks for the bank's 404 again. Only after that does it reset the queue fields of its own ID and wait for the status `voided`. The status is written before the void is sent, so the tool then waits up to three minutes for the payment to leave `pending_payments` and checks that the bank stores the decision `voided` for it. The bank emulator keeps decisions only in memory: if its pod restarts before this check, the drill ends with an error. Then it checks that at that moment the Ledger has no postings and no processing mark for this payment. Finally, it waits for the manual review metric to return to zero and for the alert to clear.

The report records the observed values of `recovery_attempts` and `retry_after`. The time at which the tool saw an attempt differs from the actual time of the attempt because of the polling interval; the report does not establish the exact duration between all attempts. Recovery runs on its own schedule, so the intervals may be longer than the configured delay. After a rollout, old metric series of finished pods may remain in Prometheus for up to five minutes: as long as their last value is 1, the alert stays active. The script waits up to eight minutes after the payment has finished for the alert to clear, and reports the last values on a timeout.

## If the drill was interrupted

In `finally` the script tries to delete the temporary Deployment variables, wait for the rollout, resume Argo CD reconciliation and delete its lock. A forced end of the process, a computer shutdown or loss of access to the Kubernetes cluster may prevent the cleanup. After a failure, check the report and the cluster:

```powershell
kubectl -n highload get deployment payments-api
kubectl -n highload describe deployment payments-api
kubectl -n argocd get application highload -o yaml
kubectl -n highload get configmap recovery-drill-lock
```

If the Deployment still has the temporary variables of this very drill, and they were absent before it, delete them, wait for the rollout, then remove the annotation and delete the remaining lock:

```powershell
kubectl -n highload set env deployment/payments-api ASPNETCORE_ENVIRONMENT- Recovery__DrillPaymentId-
kubectl -n highload rollout status deployment/payments-api --timeout=240s
kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile-
kubectl -n highload delete configmap recovery-drill-lock
kubectl -n argocd get application highload
```

Do not reset `manual_review` by hand until you have checked the ID from the report, the current status of the payment and the bank's answer. The script does not return the payment to processing if the bank check fails; its state may need manual review. If the fault was turned off before the move to manual review, the synthetic payment may finish on the next recovery pass.
