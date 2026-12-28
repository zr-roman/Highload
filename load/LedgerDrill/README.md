# Drill: the Ledger falls behind

**English** | [Русский](README.ru.md)

`LedgerDrill` checks the `LedgerConsumerBacklog` alert in the local `k3d-highload` cluster. You need a running Kubernetes cluster and Docker Desktop, the `grafana/k6:2.2.0` image, Prometheus with the rules rolled out, and access to the UI at `http://localhost:8080`. Run it from the repository root with no other load.

The preflight check does not stop the Ledger and does not create payments:

```powershell
cd E:\Projects\Highload
dotnet run --project load/LedgerDrill -c Release -- --preflight
```

The drill sends up to 7200 requests for the test merchant `889945672`; the payments and journal records stay in the databases. While the Ledger is stopped, payments are accepted and balance updates are postponed. The drill temporarily suspends the synchronization of the Argo CD application, restores the original number of replicas, and then removes only the annotation it set itself. There must be enough free space on the Docker disk. Do not run it during other changes to the cluster.

```powershell
cd E:\Projects\Highload
dotnet run --project load/LedgerDrill -c Release
```

The scenario checks readiness, the eight partitions and zero lag, stops the Ledger, creates up to six batches of 60 seconds at a rate of 20 requests/s and waits for the alert to fire. It ends the drill if metrics disappear, the load has errors or the time limits run out. After recovery it checks zero lag, that the alert has cleared, and a sample of up to 20 captured payments of this run: each must have three postings and one processing mark. This is a sample check. The actual number of requests sent is visible in the k6 logs; a 201/202 by itself does not prove the final status.

The results and logs are saved in `load/reports/ledger-drill-<UTC>-<id>/`, which is excluded from Git. The first Ctrl+C cancels the work and starts the recovery; a sudden end of the process, loss of the cluster or a computer crash may prevent it. In that case, if there were originally two replicas, restore by hand:

```powershell
kubectl -n highload scale deployment/ledger-service --replicas=2
kubectl -n highload rollout status deployment/ledger-service --timeout=180s
kubectl -n argocd annotate application highload argocd.argoproj.io/skip-reconcile-
kubectl -n argocd get application highload
```

If the original number of replicas was not two, use it instead of `2`. If `skip-reconcile` was set before the start, the scenario refuses to begin. Do not remove an annotation set by someone else. Kafka storage is limited by time and size: do not leave the Ledger stopped and assume that the whole backlog is guaranteed to be kept.
