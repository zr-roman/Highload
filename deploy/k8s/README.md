# The platform in Kubernetes (k3d)

**English** | [Русский](README.ru.md)

The services of the platform, the React UI, the webhook test receiver, PostgreSQL, Kafka, Redis and a telemetry dashboard in a k3d cluster. PostgreSQL is three instances under the CloudNativePG operator with synchronous replication; how it survives the failure of the node with the primary is described in [docs/postgres-failover.md](../../docs/postgres-failover.md).

| Manifest | What | Port in the cluster |
|---|---|---|
| `kafka.yaml` | Kafka 4.3.2 under the Strimzi operator: three nodes (a broker and a KRaft controller in each), one per cluster node; the topic `payments.captured` has 3 replicas, `min.insync.replicas` 2 | `kafka-kafka-bootstrap:9092` |
| `redis.yaml` | Redis without persistence | `redis:6379` |
| `mongodb.yaml` | MongoDB 8 for the history, one instance and a local-path volume of 5 GiB | `mongodb:27017` |
| `dashboard.yaml` | Aspire dashboard: UI and OTLP receiver | `dashboard:18888`, `dashboard:18889` |
| `bank-emulator.yaml` | the bank emulator (Go), one replica: decisions in memory | `bank-emulator:5300` |
| `antifraud.yaml` | the antifraud service (Python) | `antifraud:8000` |
| `frontend.yaml` | the React application, two NGINX replicas without root | `frontend:8080` |
| `payments-api.yaml` | Payments.Api, from 2 to 4 replicas on different nodes | `payments-api:8080` |
| `ledger-service.yaml` | Ledger.Service | `ledger-service:8080` |
| `history-service.yaml` | History.Service: Kafka events and the list of final payments from MongoDB | `history-service:8080` |
| `history-ingress.yaml` | the payment lists from PostgreSQL and MongoDB through Traefik | `/merchants/...`, `/history/merchants/...` |
| `ingress.yaml` | `/` is React; `/payments`, `/balances`, `/invariants` are the API through Traefik | `localhost:8080` from outside |
| `traefik.yaml` | Traefik: a connection timeout of 1 s instead of 30 and a retry of the request on another pod | — |
| `hpa.yaml` | HorizontalPodAutoscaler of Payments.Api: 2–4 replicas by CPU | — |
| `otel-collector.yaml` | OpenTelemetry Collector: telemetry of the services, with metrics to Prometheus and everything to the Aspire dashboard | `otel-collector:4317` |
| `dashboards/` | the Grafana dashboards «Платежи» (Payments), «Устойчивость» (Resilience) and «Вебхуки» (Webhooks): JSON from which kustomize makes a ConfigMap | — |
| `monitors.yaml` | what else Prometheus collects: Traefik and Argo CD | — |
| `alerts.yaml` | Prometheus alert rules | — |
| `postgres.yaml` | PostgreSQL: a CloudNativePG cluster of three instances and the `ledger` database; the operator generates the password (Secret `pg-app`) | `pg-rw:5432` is the primary |
| `network-policies.yaml` | who may connect to whom inside `highload`: everything is closed, only what is needed is open ([docs/security.md](../../docs/security.md)) | — |
| `pdb.yaml` | PodDisruptionBudgets for the API, the Ledger and the frontend: an available replica remains during `kubectl drain` | — |

MongoDB uses a persistent volume on the disk of one k3d node. If that node is lost, the instance cannot move its local data automatically. Access to port 27017 is allowed for pods with the label `app.kubernetes.io/name: history-service`. MongoDB authentication is not enabled in this test environment. History.Service connects to MongoDB and Kafka inside the cluster and sends telemetry to the OpenTelemetry Collector.

The payment list from PostgreSQL is available at `http://localhost:8080/merchants/42/payments`, and from MongoDB at `http://localhost:8080/history/merchants/42/payments`. Traefik strips the `/history` prefix before sending the request to History.Service. The filter parameters and the cursor are passed in the same way in both routes. The MongoDB history contains final payments and may lag behind PostgreSQL.

## Running

1. **The cluster** (once):
   ```powershell
   k3d cluster create highload --agents 2 --api-port 127.0.0.1:6550 -p "127.0.0.1:8080:80@loadbalancer" `
     --k3s-arg "--kube-controller-manager-arg=node-monitor-grace-period=20s@server:0"
   kubectl -n kube-system scale deployment/coredns --replicas=2
   ```
   Use three nodes. On one laptop a fourth node is one more k3s instance on the same cores, and in our tests it slowed down the database switchover ([experiment](../../docs/postgres-failover.md#a-fourth-node-an-experiment)). Fault tolerance comes from second replicas of the services on different nodes, not from the number of nodes.

   The API port is set explicitly and is below 49152. Without `--api-port` k3d takes a random port from the dynamic range, and after a reboot Windows (WinNAT, Hyper-V) reserves its own blocks in this range: if the cluster's port falls into such a block, the k3d load balancer fails to start with the error `bind: An attempt was made to access a socket in a way forbidden by its access permissions`, and `kubectl` does not connect. To see the occupied blocks: `netsh interface ipv4 show excludedportrange protocol=tcp`. Both ports are bound to `127.0.0.1`: without an address Docker listens on all interfaces of the laptop, and the platform is visible from the local network. For the second CoreDNS replica see [below](#coredns-in-two-instances).

   `node-monitor-grace-period=20s` instead of the default 50 s: Kubernetes notices a stopped node in ~15 s rather than ~50, and Traefik stops sending requests to the pods on it sooner ([experiment](../../docs/observability.md#failure-detection-time-50-s--20-s)). The cost: a node that is silent for longer than 20 s is considered dead, and pods are evicted from it, which also happens when the server-0 container is restarted. On an existing cluster:
   ```powershell
   docker exec k3d-highload-server-0 sh -c "printf 'kube-controller-manager-arg:\n  - node-monitor-grace-period=20s\n' > /etc/rancher/k3s/config.yaml"
   docker restart k3d-highload-server-0
   ```
   The file lives in the node's container: `k3d cluster delete` erases it.

   After a laptop reboot or a Docker Desktop restart the cluster does not start by itself: `k3d cluster start highload`. After the start run `.\deploy\backup-after-start.ps1`: it backs up PostgreSQL if the last backup is older than a day ([why](../../docs/postgres-failover.md#a-backup-after-the-cluster-starts)).
2. **The service images** do not need to be built. CI builds them and publishes them to `ghcr.io/zr-roman/<service>:<commit>`, and writes the tags into `kustomization.yaml` (the `images:` block). The cluster pulls the images itself: they are public. The nodes also pull the images of Kafka (the Strimzi operator), Redis and the dashboard themselves.

   Without CI or without internet access there is `deploy/release.ps1`: it builds the image on the laptop under the same name, loads it into the nodes (`k3d image import`, `imagePullPolicy: IfNotPresent`, so the cluster will not go to the registry for it), commits the tag and pushes the commit. Without internet access add `-NoPush` ([rolling out a new version](#rolling-out-a-new-version)).
3. **Passwords.** The PostgreSQL password is not stored in git at all: the CloudNativePG operator generates it in the cluster (Secret `pg-app`), and the services read it from there. The operator is `deploy/argocd/cnpg.yaml`, installed by Argo CD; it is needed before the platform (step 5): without it the cluster does not know the `Cluster` and `Database` types. The Grafana password is in git in encrypted form: `deploy/monitoring/secrets/grafana-admin-sealed.yaml` is a SealedSecret. Only the Sealed Secrets controller in the cluster (`deploy/argocd/sealed-secrets.yaml`, installed by Argo CD) can open it: it has the private key, while `kubeseal` on the laptop encrypts with the public one. The controller is needed before the platform (step 5): without it the cluster does not know the `SealedSecret` type.

   **kubeseal** (once):
   ```powershell
   $v = "0.41.2"
   Invoke-WebRequest "https://github.com/bitnami/sealed-secrets/releases/download/v$v/kubeseal-$v-windows-amd64.tar.gz" -OutFile "$env:TEMP\kubeseal.tar.gz"
   New-Item -ItemType Directory -Force "$HOME\bin" | Out-Null
   tar -xzf "$env:TEMP\kubeseal.tar.gz" -C "$HOME\bin" kubeseal.exe
   [Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path", "User") + ";$HOME\bin", "User")
   ```

   **Encrypting again** is needed on a new cluster (its controller has a new key and will not open the old files) or when a password changes:
   ```powershell
   kubectl -n monitoring create secret generic grafana-admin --from-literal=admin-user=admin --from-literal=admin-password='<password>' --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/monitoring/secrets/grafana-admin-sealed.yaml
   ```
   Then commit and push: Argo CD applies the SealedSecret, and the controller updates the Secret. Grafana reads the password at startup, so after a change run `kubectl -n monitoring rollout restart deployment/monitoring-grafana`.

   The Telegram bot token for Alertmanager is a SealedSecret too. The token is issued by @BotFather (`/mybots` → bot → API Token). Enter it at the masked prompt:
   ```powershell
   $token = Read-Host "Bot token" -MaskInput
   kubectl -n monitoring create secret generic alertmanager-telegram --from-literal=bot-token=$token --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/monitoring/secrets/alertmanager-telegram-sealed.yaml
   Remove-Variable token
   ```

   The keys of the PostgreSQL backup store (`backup-store.yaml`) are also a SealedSecret. The keys are random and there is no need to remember them: only RustFS and the Barman Cloud plugin read them, from the same Secret.
   ```powershell
   $key = -join ((48..57) + (97..122) | Get-Random -Count 20 | % { [char]$_ })
   $secret = -join ((48..57) + (65..90) + (97..122) | Get-Random -Count 40 | % { [char]$_ })
   kubectl -n highload create secret generic backup-store --from-literal=ACCESS_KEY_ID=$key --from-literal=ACCESS_SECRET_KEY=$secret --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/k8s/backup-store-sealed.yaml
   ```
   Kafka is run by the Strimzi operator (`deploy/argocd/strimzi.yaml`), which is also installed by Argo CD and is also needed before the platform: without it the cluster does not know the `Kafka`, `KafkaNodePool` and `KafkaTopic` types.

   Backups are made by the Barman Cloud plugin (`deploy/argocd/barman-cloud.yaml`), which needs cert-manager (`deploy/argocd/cert-manager.yaml`). Argo CD installs both, and both are needed before the platform: without the plugin the cluster does not know the `ObjectStore` type. The order: `cert-manager.yaml`, wait for Healthy, then `barman-cloud.yaml`.

   **The controller's key** is the only thing that is not in git, and without it the files in git cannot be opened. Save it outside the repository (in a password manager):
   ```powershell
   kubectl -n kube-system get secret -l sealedsecrets.bitnami.com/sealed-secrets-key -o yaml > "$HOME\sealed-secrets-key.yaml"
   ```
   To restore it on a new cluster: `kubectl apply -f "$HOME\sealed-secrets-key.yaml"`, then `kubectl -n kube-system rollout restart deployment/sealed-secrets-controller`, because the controller reads the keys at startup; there is no need to encrypt again. The controller issues a new key every 30 days (it keeps the old ones and uses them to open old files): it is worth saving the keys again after each new one.

4. **Stop the docker compose containers**: there is not enough memory for both environments at once:
   ```powershell
   docker compose down
   ```
5. **Deploy through Argo CD.** Only Argo CD itself is installed by hand; it takes the rest from git. The order matters: the resources of the cluster are `SealedSecret`, the PostgreSQL `Cluster`, `Kafka`, the backup `ObjectStore`, `ServiceMonitor` and `PrometheusRule`, and their types appear in the cluster only together with the operators and the monitoring.
   ```powershell
   # Argo CD; this cluster does not need dex (sign-in through SSO)
   kubectl create namespace argocd
   kubectl apply -n argocd --server-side -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
   kubectl -n argocd scale deployment/argocd-dex-server --replicas=0
   kubectl -n argocd get pods -w                     # all 1/1

   # the namespace of the platform, before the operators
   kubectl apply -f deploy/k8s/namespace.yaml

   # the operators and Traefik settings
   kubectl apply -f deploy/argocd/sealed-secrets.yaml -f deploy/argocd/cnpg.yaml -f deploy/argocd/strimzi.yaml -f deploy/argocd/cert-manager.yaml -f deploy/argocd/cluster.yaml
   kubectl -n argocd get applications -w             # all Synced and Healthy

   # the backup plugin (it needs a ready cert-manager) and the monitoring
   kubectl apply -f deploy/argocd/barman-cloud.yaml -f deploy/argocd/monitoring.yaml
   kubectl -n argocd get applications -w

   # the platform
   kubectl -n kube-system wait --for=condition=complete job/helm-install-traefik-crd job/helm-install-traefik --timeout=180s
   kubectl apply -f deploy/argocd/highload.yaml
   kubectl -n highload get pods -w
   ```
   The `highload` namespace is created before the operators although it belongs to the `highload` application: Strimzi watches only that namespace (`watchNamespaces`) and puts its RoleBindings there. Without the namespace the strimzi synchronization fails with `namespaces "highload" not found`; Argo CD retries it with increasing delays, and it succeeds once the namespace appears. The `highload` application then adopts the namespace: the manifest is the same.

   The Sealed Secrets key (step 3) is brought back before the `sealed-secrets` application: the controller then finds it at its first start, and no restart is needed.

   Waiting for the Traefik jobs is needed only on a fresh cluster: k3s installs Traefik and its resource types (`Middleware`, `ServersTransport` from `traefik.yaml`) a minute after the cluster is created, and without them the synchronization of the `highload` application fails with `no matches for kind "Middleware"`. If the command answers `not found`, the jobs have not been created yet; repeat it in a few seconds.
   Until Kafka is ready, Ledger.Service crashes while checking the topic and restarts (`CrashLoopBackOff`); this is normal, and in a minute or two all pods are `Running` and `1/1`. Payments.Api starts without Kafka: it checks the topics only before it publishes the first batch from the outbox. Both services crash while PostgreSQL has no replica: with synchronous replication and `dataDurability: required` a COMMIT waits for a replica, the first instance of a service hangs on committing the schema with its advisory lock, and the second waits for the lock longer than `statement_timeout` and fails with `57014`. When `kubectl -n highload get cluster pg` shows `Cluster in healthy state`, the pods come up by themselves; to avoid waiting for the restart pause, run `kubectl -n highload rollout restart deployment/payments-api`.

## Checking

Everything is available through Traefik at `http://localhost:8080` (`ingress.yaml`): Traefik distributes requests over all ready pods and does not break when they restart, unlike `kubectl port-forward`.

| Address | Where to |
|---|---|
| `http://localhost:8080/` | React UI |
| `http://localhost:8080/payments` | Payments.Api |
| `http://localhost:8080/balances/...`, `/invariants` | Ledger.Service |
| `http://dashboard.localhost:8080` | telemetry dashboard (in a browser) |

```powershell
$body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
$headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
Invoke-RestMethod -Method Post -Uri http://localhost:8080/payments -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:8080/balances/merchants/42
Invoke-RestMethod http://localhost:8080/invariants
```

The load is the same k6 scenario, with the address set through `BASE_URL`:
```powershell
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=60s load/payments.js
```

PostgreSQL: which instance is the primary, how many connections the services have, and whether synchronous replication is working:
```powershell
kubectl -n highload get cluster pg
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -c "select datname, usename, count(*) from pg_stat_activity where datname in ('payments','ledger') group by 1,2"
kubectl -n highload exec $p -c postgres -- psql -U postgres -c "select application_name, state, sync_state from pg_stat_replication"
```

## Rolling out a new version

Argo CD synchronizes the cluster from git (`deploy/argocd/highload.yaml`), so a new version is rolled out through git, not through `kubectl`. Backend CI checks and releases the backend services that changed. Frontend CI checks React and its Docker image, publishes `ghcr.io/zr-roman/frontend:<commit>` and commits the tag to Kustomize. Argo CD rolls out the new version after that commit. The details are in [docs/gitops.md](../../docs/gitops.md#rolling-out-a-new-version).
```powershell
git push                                  # then CI; a few minutes later, the commit "Release: … (CI)"
git pull                                  # the bot's commit, before committing your own
kubectl -n highload rollout status deployment/payments-api
```
Without CI or without internet access, a script builds the image here under the same name, loads it into the nodes, commits the tag and pushes the commit:
```powershell
.\deploy\release.ps1 -Services payments-api
```
Without internet access add `-NoPush`: the script then only commits the tag locally (the base images and dependencies must already be cached). Argo CD deploys it after you push the commit.

Argo CD notices the new tag within 3 minutes, or at once with the Refresh button. To roll back, `git revert` the `Release: ...` commit and `git push`: the tag returns to the previous one, and the previous image is in ghcr.io.

## Deleting

```powershell
kubectl delete -k deploy/k8s     # everything, including the Kafka volume
k3d cluster delete highload      # or the whole cluster
```

## CoreDNS in two instances

k3s runs a single instance of CoreDNS. If the node it lives on goes down, the cluster loses DNS and no new pod will start: Payments.Api and Ledger.Service resolve `pg-rw`, `kafka-kafka-bootstrap` and `redis` by name. A second replica on another node:
```powershell
kubectl -n kube-system scale deployment/coredns --replicas=2
kubectl -n kube-system get pods -l k8s-app=kube-dns -o wide     # the replicas must be on different nodes
```
CoreDNS is a system component of k3s, not part of `deploy/k8s`; after a server restart k3s may go back to one replica, in which case repeat the command.

## Monitoring

Prometheus and Grafana (the kube-prometheus-stack chart) are installed by Argo CD: `deploy/argocd/monitoring.yaml`, with the settings in `deploy/monitoring/values.yaml`. The Grafana administrator password is the SealedSecret `deploy/monitoring/secrets/grafana-admin-sealed.yaml`, the third source of the `monitoring` application (how to encrypt it is in step 3 above):
```powershell
kubectl apply -f deploy/argocd/monitoring.yaml
```
Three dashboards, «Highload · Платежи» (Payments), «Highload · Устойчивость» (Resilience) and «Highload · Вебхуки» (Webhooks), are in `deploy/k8s/dashboards/`. Grafana loads them automatically. They can be changed in the Grafana UI but not saved: for a changed dashboard, use Export → JSON → a file in `dashboards/` → commit.

Grafana is not exposed outside the cluster. Use port forwarding to open it locally:
```powershell
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80     # http://localhost:3000, admin and the password from the Secret
```

The alerts are in `deploy/k8s/alerts.yaml` (PrometheusRule): an unavailable Payments.Api pod, 5xx to clients, a stuck outbox, PostgreSQL backups, stuck payments and antifraud fail open, a NotReady node, CrashLoopBackOff. Alertmanager sends fired alerts to Telegram (`deploy/monitoring/values.yaml`); they are also visible in its UI and in Grafana (Alerting → Alert rules, source Alertmanager).
```powershell
kubectl -n monitoring port-forward svc/monitoring-alertmanager 9093:9093    # http://localhost:9093
kubectl -n monitoring port-forward svc/monitoring-prometheus 9090:9090      # http://localhost:9090/alerts shows the rules and their state
```

What is on the dashboards, why the monitoring is pinned to server-0 and what the node failure experiments showed is in [docs/observability.md](../../docs/observability.md).

