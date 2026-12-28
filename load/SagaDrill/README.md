# SagaDrill: checking recovery of the payment saga

**English** | [Русский](README.ru.md)

SagaDrill runs a drill in the Kubernetes cluster: it creates test payments, simulates failures of the antifraud service, Redis and Payments.Api, and checks how the saga completes payments and recovers. The results of the checks and the measurements are saved in a report.

**Run it only in a separate test environment.** The tool creates payments and postings that stay in the databases, temporarily stops services and changes Argo CD settings. During the experiment alerts may fire and notifications may arrive, including in Telegram if configured. Do not run other load tests at the same time.

## What is checked

The phases of a full run are executed in order. If the preflight check or one of the phases fails, the following phases are skipped.

1. **Preflight check (`preflight`)** checks the state of Argo CD and the antifraud service, that the Prometheus rules match the file `deploy/k8s/alerts.yaml`, and that a payment passes through the platform (`deploy/smoke.ps1`). It then runs a warm-up load and checks that the antifraud service answers (fewer than 5% of checks without a decision) and that the metrics of the dashboard and the saga alerts exist. Even this mode creates test payments.
2. **Payments denied by the antifraud service (`deny`).** This phase checks that such payments are canceled, that no unfinished payments remain, and that the Ledger receives only captured payments.
3. **Antifraud service unavailable (`outage`).** This phase stops the service under load and starts it again. It checks the handling of payments above and below the fail-open threshold, the completion of waiting payments, that the `PaymentsStuckInAuthorized` and `AntifraudFailingOpen` alerts fire and clear, and that the `PaymentsStuckInCreated` alert does not fire.
4. **Redis unavailable (`redis`).** This phase temporarily stops all Redis replicas together with Sentinel. It checks the local rate limiting of Payments.Api and the completion of waiting payments after Redis is restored. Alerts are not checked in this phase: `outage` checks them.
5. **Forced termination of Payments.Api (`kill`).** This phase temporarily sets `ANTIFRAUD_VELOCITY_LIMIT=0` for the antifraud service (its pods restart because of this, and once more after the phase) and, under load, forcibly deletes all Payments.Api pods without a grace period. It checks the recovery of interrupted sagas, and the cancellations at the bank emulator on a sample of up to 200 payments.

Every phase also checks that all payments got a final status, that the Ledger contains only captured payments, and that its invariants hold. In `deny`, `outage` and `redis` the saga metrics are additionally reconciled with the database (not in `kill`: the metrics of killed pods are lost), and in the phases that stop services, the return of the cluster to its original state is checked.

The result applies to the conditions of the specific run and does not prove correctness under all possible failures.

## Before running

### Tools

- Install the .NET 10 SDK, `kubectl`, `git` and a local `k6`, all available in `PATH`.
- The smoke test needs PowerShell: `powershell` on Windows, `pwsh` (PowerShell 7) on other systems.
- The repository sets `TargetFramework` outside `SagaDrill.csproj`, so build the project only inside the repository.

### Cluster

- Start the project's Kubernetes cluster with Argo CD, Prometheus and the services; Traefik must be available at `http://localhost:8080` (k6 and the requests to the Ledger go through it).
- The tool accesses the following components of the cluster:
  - the PostgreSQL cluster `pg` in the `highload` namespace: queries run through `kubectl exec` in the primary's pod, no separate port is needed;
  - Prometheus: `svc/monitoring-prometheus` in the `monitoring` namespace;
  - the bank emulator: `svc/bank-emulator`, port 5300, only in the `kill` phase;
  - Argo CD: the `highload` application in the `argocd` namespace.
- Run the tool from the repository root. It needs these files:
  - `load/payments.js`;
  - `deploy/smoke.ps1`;
  - `deploy/k8s/alerts.yaml`;
  - `deploy/k8s/dashboards/payments.json`;
  - `src/Payments.Api/appsettings.json`;
  - `deploy/k8s/payments-api.yaml`.

  If any file is missing, the tool stops at once.
- Check the current Kubernetes context. The tool **does not check** the context: it runs commands in whichever cluster `kubectl` currently points at and may stop services there. For the local cluster `k3d-highload` is expected.

### State of the cluster

- The Argo CD application `highload` must be `Synced` and `Healthy`, with automatic correction of changes (`selfHeal`) enabled; the antifraud service must be ready.
- Prometheus must be collecting metrics and have the rules of the `highload.saga` group loaded. They must match `deploy/k8s/alerts.yaml` in your working copy: missing or extra rules are a preflight error. If you have just changed the rules, wait for Argo CD to apply them.
- For the `outage` and `redis` phases, `Antifraud:FailOpenBelowAmount` in the Payments.Api settings must be greater than 0: with 0 fail-open is off, and the phase stops.
- Before each phase there must be no payments in progress, and the outbox queue must be empty (the tool waits up to `--settle` seconds and then stops). If the platform has just been restarted, or recovery is still running after the previous run, wait.
- Automatic Argo CD synchronization must be enabled, and the antifraud Deployment must not have the `ANTIFRAUD_VELOCITY_LIMIT` variable: otherwise `outage`, `redis` and `kill` refuse to start, treating it as leftovers of an interrupted run.
- The payments and journal databases must be consistent with each other. The Ledger check compares the number of captured payments in the **whole** Payments database with the number of payments in the journal, not only the payments of the phase. Payments created by hand or by another load, or a cleanup of only one of the databases, will cause an error.
- The `deny` phase needs an antifraud velocity limit of 100 payments per minute per merchant, and merchant 1 receiving about 10% of the payments from `load/payments.js`. Hence the minimum `--rate 20`: at a lower rate there will be no denials.
- Make sure there is enough space on the disk and the database volumes for new payments and the report. Do not change the configuration of the cluster during the drill.

Checking from PowerShell:

```powershell
cd E:\Projects\Highload
kubectl config current-context
kubectl get nodes
kubectl -n argocd get application highload
kubectl -n highload get pods
dotnet --version
k6 version
```

## Running

See all parameters without running the drill:

```powershell
cd E:\Projects\Highload
dotnet run --project load/SagaDrill -c Release -- --help
```

Run the preflight check, which creates test payments and a warm-up load:

```powershell
cd E:\Projects\Highload
dotnet run --project load/SagaDrill -c Release -- --only preflight
```

By default a full run takes about 35 minutes, of which the phase with the antifraud service turned off takes about 15 minutes:

```powershell
cd E:\Projects\Highload
dotnet run --project load/SagaDrill -c Release
```

A single phase can be run together with the mandatory preflight check:

```powershell
dotnet run --project load/SagaDrill -c Release -- --only deny
dotnet run --project load/SagaDrill -c Release -- --only outage
dotnet run --project load/SagaDrill -c Release -- --only redis
dotnet run --project load/SagaDrill -c Release -- --only kill
```

Run these commands separately, waiting for the previous run to finish. By default the tool itself opens a temporary `port-forward` to Prometheus on a free port. If you have already opened a connection yourself, you can pass its address:

```powershell
dotnet run --project load/SagaDrill -c Release -- --only preflight --prometheus http://localhost:9090
```

## Parameters

Durations are in seconds. All numeric parameters must be positive. Parameters of a phase that is not part of the run have no effect (for example, `--down` together with `--only redis`), but their values must still be numbers.

| Parameter | Default | Purpose |
| --- | --- | --- |
| `--only` | all phases | `preflight`, `deny`, `outage`, `redis` or `kill`; for a single phase the preflight check always runs. |
| `--rate` | 50 | The target k6 rate in payments per second; at least 20 for the `deny` phase. |
| `--warmup` | 150 | The duration of the warm-up; at least 30. |
| `--deny` | 180 | The duration of the load in the denials phase. |
| `--before` | 60 | The load before the antifraud service or Redis is turned off. |
| `--down` | 450 | How long the antifraud service is off; at least 420, so that the alerts have time to fire. |
| `--after` | 240 | The load after the antifraud service or Redis is restored. |
| `--redis-down` | 120 | How long Redis is off; at least 60. |
| `--kill-load` | 180 | The duration of the load with the Payments.Api pods terminated in the middle; at least 120. |
| `--settle` | 120 | The wait for payments to finish, the Ledger to process them, alerts to clear and Argo CD to synchronize after the load. |
| `--prometheus` | automatic `port-forward` | The HTTP address of an available Prometheus. |

For example, to increase the time the antifraud service is off:

```powershell
dotnet run --project load/SagaDrill -c Release -- --only outage --down 480
```

## Result and report

Exit code:

| Code | Value |
| --- | --- |
| 0 | All checks passed. |
| 1 | At least one check failed, invalid parameters, or an error while working with the cluster. |
| 130 | The run was stopped with Ctrl+C. |

The path to the report is printed to the console: `load/reports/saga-drill-<date-time>/report.md`. Next to it are the k6 results and output (`<phase>-k6.json` and `<phase>-k6.txt`) and the logs of the temporary connections (`prometheus-port-forward.txt`, `bank-port-forward.txt`).

The report starts with a summary of the checks: ✓ means the check passed, ✗ means it failed; the details of each phase follow. The header shows the commit and whether there are uncommitted changes. If a phase did not run, the summary says why (for example, the previous one failed). In the console such checks are marked `FAIL`.

What is important to know:

- The report is written **only at the end of the run**. After Ctrl+C, a forced termination or an early failure (for example, Prometheus is unavailable) there will be no report; only the k6 files and the logs will remain.
- Exceeding the k6 thresholds (k6 exit code 99) does not count as a failure and does not stop the drill: the k6 numbers go into the report.
- If the preflight check fails, the remaining phases do not start: the reason will be in the console and the report. The smoke test and the warm-up may already have created payments.

### Typical preflight failures

| What failed | What is probably wrong |
| --- | --- |
| Argo CD: `selfHeal` is off | Left over from an interrupted run: `kubectl apply -f deploy/argocd/highload.yaml`. |
| Argo CD is not `Synced` or not `Healthy` | Wait for the synchronization or look into the `highload` application. |
| The `highload.saga` rules are not loaded, extra or missing | Argo CD has not yet applied the latest commit of `deploy/k8s/alerts.yaml`. |
| Antifraud: not all replicas are ready | Wait for the antifraud pods to become ready. |
| A payment does not pass through the cluster | See the `Smoke:` message in the report: it names the step of `deploy/smoke.ps1` that failed. |
| Antifraud: 5% or more without a decision | The platform is not warmed up yet, or the antifraud service is unavailable (Redis, pods). |
| Panel and alert queries without series | A metric was renamed in the code or has different labels; the report shows which metrics exist in Prometheus. |

## Recovery after an interruption

In the `outage`, `redis` and `kill` phases the tool temporarily turns off automatic Argo CD synchronization and, after completion or an error, tries to restore the original settings and number of replicas. The first Ctrl+C requests a stop and recovery; wait for it to finish. A second Ctrl+C, a forced end of the process, a computer failure or a recovery error may leave the cluster in a changed state. If the recovery failed, the tool prints the commands for restoring by hand.

After an interruption, check the antifraud service and Redis replicas, the `ANTIFRAUD_VELOCITY_LIMIT` variable in the antifraud Deployment and automatic Argo CD synchronization:

```powershell
kubectl -n highload get deployment antifraud payments-api
kubectl -n highload get statefulset redis
kubectl -n highload describe deployment antifraud
kubectl -n argocd get application highload -o yaml
```

If necessary, restore the **original** settings of the cluster. Take the number of replicas `N` from the manifests in `deploy/k8s` (or from the `get` output above, if the tool had time to print it):

```powershell
# Restore automatic synchronization and selfHeal
kubectl apply -f deploy/argocd/highload.yaml

# The antifraud after the outage phase
kubectl -n highload scale deployment/antifraud --replicas=N

# Redis after the redis phase
kubectl -n highload scale statefulset/redis --replicas=N

# The antifraud after the kill phase
kubectl -n highload set env deployment/antifraud ANTIFRAUD_VELOCITY_LIMIT-
```

Then wait for the services to become ready, and check that the application is available, the Argo CD status and the alerts in Prometheus. A Redis restart may affect the data stored in it; take this into account in advance when preparing the test environment.
