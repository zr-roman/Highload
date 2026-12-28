# PostgreSQL in the cluster: CloudNativePG and a failure of the primary

**English** | [Русский](postgres-failover.ru.md)

PostgreSQL moved from the host to the k3d cluster under the CloudNativePG operator: three instances on three nodes, with synchronous replication. The main question of the stage is what a payment sees when the node with the primary dies: whether a payment confirmed to the client is lost (RPO) and how long the service is unavailable (RTO). The answer, measured in four experiments: **RPO is zero, RTO is 45–55 seconds**, and almost all of that time is failure detection and promotion of a replica, which the service's settings do not affect. The second question is what to do when replicas do not help: a mistaken `DELETE FROM payments` reaches all three instances in milliseconds. The answer is backups and point-in-time recovery: **all 73,364 payments were restored to a new cluster in 79 seconds** ([the drill](#backups-and-point-in-time-recovery)). The cluster and the manifests are in [deploy/k8s/README.md](../deploy/k8s/README.md), and the earlier node failure experiments are in [observability.md](observability.md).

## How it works

```
 payments-api ──┐                          ┌─► pg-1  (agent-1)   replica
                ├──► Service pg-rw ──► the primary                 ▲ WAL, synchronous: ANY 1
 ledger-service ┘    (always points        │                       │
                      to the primary)      ├─► pg-2  (server-0)  replica
                                           └─► pg-3  (agent-0)   primary
                 the CloudNativePG operator (cnpg-system) watches the instances;
                 if the primary fails, it promotes a replica and switches pg-rw
```

- **The operator** is the `cloudnative-pg` Helm chart through Argo CD: [deploy/argocd/cnpg.yaml](../deploy/argocd/cnpg.yaml). **The cluster** is the `Cluster` resource in [deploy/k8s/postgres.yaml](../deploy/k8s/postgres.yaml), and the Ledger database is the `Database` resource in the same place.
- **The services use the Service `pg-rw`**: the operator keeps it on the current primary, so the services are not reconfigured on a switchover.
- **The operator generates the password** (Secret `pg-app`), and the Deployments put it into the connection string through `$(PG_PASSWORD)`. There is no password in git at all, not even an encrypted one: the Sealed Secret `postgres` was deleted.
- **The schema** is created by the services themselves at startup, as before. The data from the host's Postgres was not moved: the cluster holds only the results of load runs, and both databases are empty at the same time, so the invariants hold.

## Decisions and why

| Decision | Why |
|---|---|
| Three instances, one per node (`podAntiAffinity: required`) | A node failure takes away one instance, never the primary together with its synchronous replica |
| Synchronous replication `ANY 1` of two replicas | COMMIT returns only when the transaction is on one more replica: a payment the client has been told about survives the death of the primary |
| `dataDurability: required`, not `preferred` | With `preferred`, writing continues without a synchronous replica, and the next failure loses data. Three instances make `required` cheap: without one of them, the remaining replica keeps writing possible. With two, `required` would stop writing until the node comes back |
| An operator, not a StatefulSet with home-made replication | Promoting a replica, switching the Service, bringing the old primary back through `pg_rewind`, cloning new replicas: the operator does all of this itself |
| local-path volumes (the node's disk) | That is how k3s works. An instance from a dead node waits for it to return, and the others work; in production, network disks or local NVMe with the same approach |
| No superuser over the network | The services own their databases (`app`) and need nothing else |
| Backups through the Barman Cloud plugin, not the built-in `barmanObjectStore` | The built-in one is deprecated; the plugin is its replacement by the same authors. The WAL archive is continuous, the base backup is daily, retention is 7 days |
| `archive_timeout: 60s` | A WAL segment goes to the archive when it is full (16 MB); under a light load this takes hours. The timeout closes it at least once a minute, and that is the most transactions that can be missing from the archive |
| The backup store is RustFS in the cluster | An S3-compatible server on which the plugin passes its tests. Since October 2025 MinIO has not published community images |
| NetworkPolicy `postgres` | 5432 only from payments-api and ledger-service; the instances to each other; the operator to the instance manager (8000); Prometheus to the metrics (9187) |

## The cost: the disk and synchronous replication

At the same load (100 payments per second) the response time grew:

| | Postgres on the host | In the cluster |
|---|---|---|
| Median | 78 ms | 156 ms |
| p95 | 110 ms | 295 ms |
| p99 | 169 ms | 883 ms |

What requests wait for, from `pg_stat_activity` under load, five samples:

| Wait | Requests per sample |
|---|---|
| `LWLock:WALWrite` | 4–11 |
| `IO:WalSync` | 1 |
| `IPC:SyncRep` | 0–2 |
| CPU | 0–1 |

One process does the `fsync` of the log, and the other commits queue behind it. The disk is a local-path volume in the container of a k3d node, inside a WSL2 virtual disk. `pg_test_fsync` on it: **211 `fdatasync` operations per second, 4.7 ms per operation**. The replicas have the same: `flush_lag` is about 11 ms, their own write plus the replica's write and the network.

Conclusion: synchronous replication roughly doubles the wait on a commit, but the main cost is the slow `fsync` of the laptop's disk, through which all commits pass. A server NVMe gives thousands of `fdatasync` per second; on it a synchronous replica costs a few milliseconds too.

## Experiment 1: failure of the node with a synchronous replica

This one happened by accident: the primary moved before the run started (see "Findings"), and the node that stopped had the replica `pg-3` (and Redis). 100 payments per second, 150 seconds, the node stopped at 18:27:16 and started at 18:28:47.

- **Writing did not stop.** The second replica was enough for a commit; this is what three instances are for.
- **There were no losses**: the database has 14,382 payments since the start of the run, and k6 has 14,315 successful responses. No payments remained in `created`: recovery resolved all 1,592 payments that had been answered with a 202. The invariants hold.
- **The cluster recovered by itself**: the node came back at 18:28:47, and at 18:29:30 it was `3/3 healthy` again.
- The client's 98 errors are 60-second timeouts of requests that went to the dead node through the k3d load balancer, as in the earlier experiments; they have nothing to do with the database.

## Experiment 2: failure of the node with the primary

The primary `pg-3` is on agent-0; Kafka, Redis and the bank are on other nodes. 100 payments per second, 150 seconds ([load/node-failure.ps1](../load/node-failure.ps1), a log entry every ~6 s, times ±6 s). The node was stopped at 18:33:54.

| Time | Event | From the stop |
|---|---|---|
| 18:34:07 | the node is NotReady; the only ready replica of payments-api is not ready: its readiness checks Postgres | +13 s |
| 18:34:13 | the operator: `Failing over`, `pg-3` unhealthy | +19 s |
| 18:34:26–33 | `pg-1` is the primary, `pg-rw` switched | ~+35 s |
| 18:34:40 | payments-api is ready again | +46 s |
| 18:35:27 | the node came back | |
| 18:36:22 | `pg-3` came back as a replica, `3/3 healthy` | |

![Payments during a failure of the primary](img/pg-failover-payments.png)

![The asynchronous part during a failure of the primary](img/pg-failover-async.png)

**RPO = 0.** Since the start of the run the database has 10,500 payments (9,716 captured, 784 declined), and k6 has 10,478 successful responses. For every "payment accepted" response there is a row on the new primary; the extra 22 are requests whose response the client did not wait for. The invariants hold.

**RTO ≈ 40 seconds**, and almost all of the client's 3,464 errors (24.8% of the run) come from it: for about 35 seconds there was not a single ready replica of payments-api, and Traefik answered 503 at once. 35 s × 100 payments per second accounts for roughly 3,500 errors. The time has three parts:

1. ~13 s: Kubernetes declares the node NotReady (`node-monitor-grace-period` 20 s, [observability.md](observability.md#failure-detection-time-50-s--20-s)). CloudNativePG starts the switch as soon as the primary's pod loses Ready.
2. ~15–20 s: the operator promotes a replica and switches `pg-rw`.
3. ~7 s: the readiness of the payments-api pods passes again.

On the charts: the response time hits the ceiling of the histogram (10 s) from 18:34 to 18:35, and the connection pool is at 16 of 16: the connections hang on to the dead primary. The outbox builds up to 46 s and is worked through within seconds after the switch; the Ledger catches up.

A payment cannot be captured without the database: errors in this window are inevitable, and the question is their form, which is what experiments 3 and 4 are about.

## Experiments 3 and 4: can the unavailability be shortened

Experiment 2 showed two places where the service itself added to the database failure: requests hung on connections to the dead primary (the pool 16 of 16, the response time at the 10 s ceiling), and all payments-api replicas dropped out of the load balancing because their readiness checked Postgres. Two experiments, one change at a time, the same scenario.

- **Experiment 3: Npgsql timeouts and readiness every 2 s.** The connection string has `Timeout=3` (connecting) and `Command Timeout` of 5/10 s (like `statement_timeout`): packets to a dead node are lost rather than rejected, and without client timeouts a request waits 30 s and a connection attempt 15. Readiness runs every 2 s instead of 5, so that the pods return faster after a switch.
- **Experiment 4: readiness without the database.** The timeouts are the same; the readiness of payments-api looks at `/health/live`, "the process is alive". The service checks the database at startup: it does not listen on HTTP until it has applied the schema.

| | Experiment 2: as it was | Experiment 3: timeouts, readiness 2 s | Experiment 4: timeouts, readiness without the database |
|---|---|---|---|
| Node NotReady | +13 s | +20 s | +22 s |
| New primary | ~+35 s | ~+38 s | ~+45 s |
| Client errors | 3,464 | 3,968 | 5,438 |
| Iterations dropped by k6 | 1,059 | 535 | 477 |
| Not served in total | 4,523 | 4,503 | 5,915 |
| p99 of all requests | 17.2 s | 5.7 s | 7.5 s |
| The longest successful request | 4.4 s | 3.2 s | 8.7 s |
| Traefik attempts with 504 / 500 | 466 / 531 | 4,596 / 251 | 1,570 / 5,336 |
| Payments in the database / successful responses | 10,500 / 10,478 | 10,515 / 10,497 | 9,182 / 9,086 |

![Experiment 3: timeouts and readiness every 2 s](img/pg-failover-timeouts-payments.png)

![Experiment 4: readiness without the database](img/pg-failover-live-readiness-payments.png)

**How many requests are not served is decided by the length of the database failure, not by the service's settings.** Requests not served (errors plus dropped iterations) divided by the time from the node stop to the return of the service give about 100 per second in all three experiments, that is, the whole load: while there is no primary, a payment cannot be captured, however the service responds. Experiment 4 lost more, but not because of readiness: Kubernetes noticed the failure 9 seconds later than in experiment 2, and the operator took longer to promote a replica. There was one run per variant, and the spread of detection (13–22 s) and promotion (15–25 s) is larger than the effect of either change.

**What the changes did affect is the form of the errors:**

- **The Npgsql timeouts shortened the tail threefold**: p99 17 → 5.7 s, and requests no longer hang on dead connections for 10–30 seconds. They were kept.
- **More frequent readiness checks of the database made things worse.** The healthy replicas dropped out of the load balancing ~8 s after the node was stopped, while the replica on the dead node was listed as ready until NotReady: its kubelet is dead and cannot say otherwise. For 12 seconds it was Traefik's *only* target: each request made 5 attempts of 1 s to the dead pod, 4,596 attempts with 504, p99 of exactly ~5.5 s.
- **Readiness without the database** removed this skew: the healthy replica stayed in the load balancing for the whole failure and answered 500 within ≤3 s, and the service came back the moment the new primary appeared, without waiting for readiness. It was kept: a shared dependency in readiness turns healthy replicas off before the dead one.

RPO in all the experiments is zero: for every successful response there is a row on the new primary.

**What really shortens it** is detection and promotion, not the service: faster detection of a dead node (cloud machine health checks, an even shorter `node-monitor-grace-period` at the cost of false failures), or a retry on the client side: the same `Idempotency-Key` after a 500/503 turns an error into a delay, without the risk of a double charge.

## Backups and point-in-time recovery

Replication protects against losing a node but not against a mistake: a `DELETE` without a `WHERE`, a bad migration, a `DROP TABLE` all reach every replica in milliseconds; that is exactly how synchronous replication works. The data can be brought back only from a backup made before the mistake.

```
 pg (primary) ──WAL───► sidecar plugin-barman-cloud ──► RustFS  s3://pg-backups/pg/
                         every segment, at least          ├── wals/   WAL archive, continuous
 pg (replica) ──────────► once a minute                   └── base/   base backup, once a day
                                                                │
          recovery to moment T:  base backup before T + WAL up to T ──► new cluster pg-restore
```

Two parts, both through the Barman Cloud plugin ([backups.yaml](../deploy/k8s/backups.yaml)):

- **The WAL archive.** The sidecar of the primary sends every closed log segment to the store. `archive_timeout` closes a segment at least once a minute; this is the RPO if the PostgreSQL cluster is lost but the backup store survives. Here the store is in the same Kubernetes cluster and on the same disks, so if everything is lost, so are the backups ([compared with production](#what-is-simplified-compared-with-production)).
- **Base backups.** A full physical copy of the data directory, taken from a replica once a day (`ScheduledBackup`). Recovery takes the last backup before the target moment and replays the WAL archive exactly up to it.

Recovery goes into a **new** cluster next to the old one, not over it: first check what came back, then move the data or switch the services.

### A backup after the cluster starts

The laptop is usually off at 03:00 UTC, when the daily base backup is scheduled. CloudNativePG starts the missed backup as soon as the cluster is up. All six backups that failed between 24 November and 28 December 2026 had started this way, off schedule; the last one 18 seconds after the node `agent-0` came up. The backup of 21 December started on time, on a running cluster, and succeeded, and so did a manual one on 28 December. The likely cause of the failures is that PostgreSQL or the store was not ready yet. This is a conclusion from the start times: the logs of those failures are gone. Nothing repeated the backup on the same day, and by 28 December the last successful one was more than a week old.

The script [deploy/backup-after-start.ps1](../deploy/backup-after-start.ps1) is run after `k3d cluster start highload`. If the last successful backup is less than a day old, it does nothing. Otherwise it waits until the cluster is ready and takes a backup.

- **It checks readiness by asking the instances, not only by reading statuses.** Right after a start Kubernetes still shows the statuses saved before the stop, and there everything is healthy. So the script goes into each PostgreSQL instance and checks that the database answers and that the port of the store opens from the pod.
- **Three successful checks in a row are needed**, 10 seconds apart: components restart several times during a start.
- **If the scheduled backup is already running, the script waits for it.** If it succeeds, no other is needed; if it fails, the script takes its own.

The script has to be run by hand: if it is forgotten, only the `PostgresBackupTooOld` alert reminds of it, when the last backup is older than 26 hours. And it does not check that the backup can be restored: the drill below does that.

### The drill: deleting all payments

The script [load/backup-drill.ps1](../load/backup-drill.ps1), without load, so that the counters can be compared exactly. The base backup had been taken about twelve minutes before the drill, so there was little WAL to replay.

| Time | Event | |
|---|---|---|
| 01:29:57 | 73,364 payments in `pg` | |
| 01:29:58 | the target moment T, by the cluster's clock | |
| 01:30:02 | `DELETE FROM payments` on the primary: 73,364 rows, 0 left in `pg` | mistake |
| 01:30:05 | the WAL segment with the deletion is in the archive (`pg_switch_wal`, otherwise a wait of up to a minute) | |
| 01:30:06 | `pg-restore` created: recovery to moment T | 0 s |
| 01:30:58 | the backup is downloaded, the WAL is replayed up to T | +53 s |
| 01:31:24 | `pg-restore` is ready: 73,364 payments of 73,364 | **+79 s** |
| 01:31:28 | the rows are moved back to `pg` (`pg_dump \| psql` inside the cluster): 73,364 | |

**Everything that existed at moment T was recovered.** Only what was written between T and the mistake would have been lost; here that is 4 seconds without load, that is, nothing. In real life T is chosen from the logs: the last moment before the mistake.

**79 seconds is for a small database.** The recovery time grows with the size of the base backup and the volume of WAL accumulated after it: a database of hundreds of gigabytes and a day of WAL already means hours. So the RTO of a recovery is set by the frequency of base backups, not only by the network speed.

| | Node failure (failover) | A mistake in the data (recovery from a backup) |
|---|---|---|
| What saves you | a replica | a backup made before the mistake |
| RPO | 0: a synchronous replica | up to moment T; if the PostgreSQL cluster is lost but the backup store survives, about `archive_timeout`, 60 s |
| RTO | 45–55 s, automatically | 79 s on this database, by hand; grows with the size of the database |
| Where the data is | on a neighboring node | in object storage |

## Repeating with one command: failure and planned maintenance

Experiments 2–4 were put together by hand: a switchover to the right node, moving a Payments.Api replica, `node-failure.ps1`, the checks afterwards. Now this is the `pg-primary` scenario of the [load/Failover](../load/Failover) tool: it puts the primary on the node to be stopped by itself (as the last step, after all cordons), moves single-copy services off it, takes measurements every 2 seconds and checks that the confirmed payments are in place. The mode `--mode drain`, instead of stopping the node, takes it out for maintenance: `kubectl drain`, the pods are evicted one by one within the PodDisruptionBudget, and CloudNativePG sees the cordoned node and switches the primary itself.

| | Node failure (`stop`) | Maintenance (`drain`) |
|---|---|---|
| New primary | after 45 s | after 25 s |
| Caused by | the node is NotReady at +15 s, then a failover | the operator's switchover as soon as the node is closed to new pods |
| Client errors | 2,820 of 7,323 (38.5%) | 1,534 of 7,347 (20.9%) |
| The longest request | 60 s | 15.6 s |
| The outbox stops building up | +62 s | +41 s |
| Payments in the database / successful responses | 4,521 / 4,503 | 5,877 / 5,813 |

RPO is zero in both cases. The RTO of a failure matched experiments 2–4 (45–55 s). Maintenance takes half as long but is not instant: the switchover in the cluster took ~20 seconds (where they go is explained below), writing is impossible all that time, and Payments.Api answers 500. A retry with the same `Idempotency-Key` would turn these errors into a delay without the risk of a double charge.

```powershell
dotnet run --project load\Failover -c Release -- --scenario pg-primary --node agent-1 --rate 50
dotnet run --project load\Failover -c Release -- --scenario pg-primary --mode drain --node agent-1 --rate 50
```

### Where the 20 seconds of a switchover go

In the `pg-primary` scenario the tool reads the logs of the CNPG operator, the PostgreSQL instances, the Barman Cloud plugin sidecar and Payments.Api from the start of the load, and arranges the relevant lines by time in the report's `switchover.md`. The flag `--pre-checkpoint` runs a `CHECKPOINT` on the primary before the failure.

The breakdown of one drain (writing is unavailable for 28 s: from the stop of the old primary to the `pg-rw` label on the new one):

| Step | s | What happens |
|---|---|---|
| Shutdown checkpoint of the old primary | 1.3 | |
| Archiving the last WAL segment | 3.2 | `barman-cloud-wal-archive` to RustFS |
| Handing over the lease, starting the promotion | 1.4 | |
| The new primary looks for the next WAL segment in the archive | 4.5 | `restore_command`, there is no such segment |
| Choosing the timeline number: is there a `00000018.history` | 6.1 | "does not exist" twice |
| Reading `00000017.history` | 2.4 | |
| End of recovery, checkpoint | 3.3 | |
| The operator moves the `pg-rw` label | 3.1 | |

About 16 of the 28 seconds are archive calls. Each costs 2.5–6 s, even a "no such file" answer: for every call the plugin starts a `barman-cloud` process (Python, boto3), which is slow on a laptop. Before the stop CNPG itself does a `CHECKPOINT` (2–8 s), but writing still goes on at that time, so it is not part of the unavailability window. That is why `--pre-checkpoint` shortened it (7.6 → 1.7 s) but not the total time. The spread between runs (20–32 s) also comes from the archive calls.

The waits are deliberate: PostgreSQL does not finish until the last WAL has gone to the archive, otherwise PITR would have a gap; the new primary chooses a timeline number that is not in the archive yet. This is the cost of PITR in a planned switch; in a node failure the first wait does not exist, since there is no primary left to archive anything. We did not try to speed up the calls in the cluster: the plugin has no settings that affect the latency of a single call (`maxParallel` is about throughput), and on a fast CPU with a nearby S3 a call costs a fraction of a second. The client errors during this time are covered by a retry with the same `Idempotency-Key`.

```powershell
dotnet run --project load\Failover -c Release -- --scenario pg-primary --mode drain
dotnet run --project load\Failover -c Release -- --scenario pg-primary --mode drain --pre-checkpoint
```

### PgBouncer: an experiment

The hypothesis: PgBouncer in front of the primary (the CloudNativePG `Pooler`, transaction mode, two replicas) will soften the switch for clients. Their connections to the pooler do not break, only the pooler's connections to the database do, and it connects to the new primary by itself. We checked this with the same `pg-primary`, and the hypothesis was not confirmed.

| | Without a pooler | Pooler, default settings | Tuned pooler |
|---|---|---|---|
| drain: client errors | **20.9%** | 65% | 33.4% |
| drain: average request | — | 3.7 s | 1.6 s |
| stop: client errors | **38.5%** | 48% | — |

**Why it is worse.** Without a pooler a request to an unavailable database fails quickly and releases its Npgsql connection. With a pooler it joins the PgBouncer queue: by default `query_wait_timeout` is 120 s. The queue holds client connections, the Npgsql pool (16) runs out, and then all requests fail, including those that arrived when the new primary was already working. In the logs of the drain run: 2,324 `connection pool has been exhausted`, 1,941 timeouts. The second reason is `server_login_retry`: after one failed attempt to log in to the database the pooler rejects all clients for 15 s without trying again (300 errors `server login has been failing, cached error`). Tuning (`query_wait_timeout` 3 s, `server_login_retry` 1 s, `server_connect_timeout` 3 s, `server_fast_close`) removed half of the harm but not all of it: the waiting moved from the client to a pooler with its own queue and error cache.

**Conclusion.** A pooler is not a means of fault tolerance. It is needed when there are more connections to the database than it can handle: hundreds of replicas or serverless functions. The platform has 2–4 replicas with 16 connections each and is nowhere near that limit, so the services go directly to `pg-rw` again, and the `Pooler` was removed. If it is ever needed, its queue has to be limited to the time a client is willing to wait, and the switch has to be measured again.

**A leader lock taken through a pooler outlives its owner.** A session advisory lock (choosing the leader of OutboxRelay and PaymentRecovery) taken through a pooler in transaction mode belongs to the pooler's server connection, not to the pod. So the locks went past the pooler, directly to `pg-rw` (`ConnectionStrings__PaymentsLeader`, `LeaderDataSource`). During the rollout the connection strings arrived before the new image, and the old code took both locks through the pooler. The owner pods went away, but the locks stayed on the pooler's connection: all four new pods waited for the leadership for 2 min 40 s, and the outbox stood still until the pooler was restarted. `LeaderDataSource` stayed in the code in case a pooler comes back; the connection string is not set now.

### A fourth node: an experiment

The hypothesis: a third worker node (`k3d node create`) will give the pods evicted during a failure a place to go and will relieve the other nodes. Before this the services got second replicas on different nodes: Traefik (until then the only entry to the cluster), Ledger.Service and antifraud. The storage stayed on three nodes: the PostgreSQL and Kafka volumes are tied to their nodes.

| drain of the primary | 3 nodes | 4 nodes |
|---|---|---|
| New primary | 25 s | 42 s |
| Client errors | 20.9% | 33.8% |
| A WAL archive call (barman-cloud) | 2.5–6 s | 5–8.5 s |

Worse, not better. The bottleneck is the same as in the section "Where the 20 seconds of a switchover go": the switch waits for WAL archive calls, and every call is a new `barman-cloud` process in Python. A fourth node is one more k3s, one more Traefik and replicas of the services on the same four laptop cores, and every such call became twice as slow. A Kafka broker failure on four nodes: the outbox was at a new replica after 13 s and Kafka kept writing with two brokers, but client errors were 5.6% against 0.9% on three ([kafka-failover.md](kafka-failover.md)). There was one run each: the spread here is large, but the direction was the same in both experiments.

One more run on four nodes gave 69% errors, but it had a cause of its own: a Redis instance that had moved to the new node became a second master, and its Sentinel was spinning on a whole core ([redis.md](redis.md), the finding about the second master). The free node itself caused this: on three nodes an evicted replica would have waited for its node.

**Conclusion.** On one machine a node is not new hardware but one more layer on the same cores. Fault tolerance comes from second replicas of the services on different nodes, not from the number of nodes, so the platform went back to three; the second replicas stayed. In production a fourth node means new cores and disks, and there it is added when resources really are short.

## Findings

1. **A cordon of the node with the primary is a switchover.** Before the first experiment both agent nodes were closed for scheduling for a minute to move metrics-server. The operator immediately wrote in the events: `Current primary is running on unschedulable node k3d-highload-agent-0, switching over from pg-3 to pg-2`, and moved the primary to an open node in an orderly way, without losing data. This is deliberate behavior: a cordon usually precedes node maintenance. The rule for experiments: no cordons after the primary has been chosen.
2. **Readiness on a shared dependency turns healthy replicas off before the dead one.** Readiness that checks Postgres takes all live replicas out of the load balancing, while the replica on the dead node stays "ready" until NotReady and gets all the traffic (experiment 3). Now the readiness of payments-api checks only the process itself, and the database is checked at startup.
3. **A new replica that starts during a failure crashes.** HPA adds replicas exactly at the moment of a failure, when the load falls on the remaining ones. Their connection retries at startup (20 s) are shorter than the database switch, so there is an `Error` and a restart, after which they come up. This happened in all three experiments with the primary.
4. **Cloning a replica waits for a checkpoint.** The copy of an empty database itself takes 3 seconds, but `pg_basebackup` waited 112 seconds for the primary's checkpoint: by default it is spread over time. After a failure this does not matter, since the old primary comes back through `pg_rewind`, but the cluster takes about two minutes to bring up a new replica.
5. **A switchover without the plugin.** `kubectl cnpg promote` does the same as a patch of the cluster's status: a new `targetPrimary` and the phase `Switchover in progress`. The switch took less than 30 seconds.
6. **The first connections of a new pod are dropped.** A pod created during a rollout failed to connect to `pg-rw` three times in ~3.5 s, although the database was working. Most likely, kube-router does not add a new pod's IP to the NetworkPolicy allow lists instantly; the retries at startup cover this. The hypothesis was not checked.
7. **The bucket does not create itself.** The plugin's documentation promises to create the bucket on first access, but the WAL archiver writes to it right away and fails with `NoSuchBucket` (`exit status 4`), and the base backup fails after it: it requires a working archive. The bucket is now created by a Job at every Argo CD synchronization ([backup-bucket.yaml](../deploy/k8s/backup-bucket.yaml)).
8. **The first backup fails while the instances are restarting.** `immediate: true` starts a backup when the schedule is created, but the sidecar appears in the pods only after they restart: `plugin is not available`. It is not repeated by itself; the next one follows the schedule. After turning the plugin on, make the first backup by hand.
9. **The sidecar is in `initContainers`.** The plugin adds the sidecar as a native Kubernetes sidecar (`restartPolicy: Always` on an init container), so it is not visible in `.spec.containers`.
10. **RustFS does not create its data directory**, and a namespace with the `restricted` profile will not let through an init container running as root, as in the examples. The data is in the root of the volume: local-path creates it writable for everyone.
11. **The switchover waits for the WAL archive, not for a checkpoint.** The suspicion was on the checkpoint of a slow disk; the logs showed that of ~28 seconds without writing about 16 are `barman-cloud` calls when the old primary stops and when the new one chooses a timeline (the section "Where the 20 seconds of a switchover go").
12. **PgBouncer made the switch worse.** The pooler's queue holds requests to an unavailable database, the client pools run out, and `server_login_retry` rejects everyone after a single failure. A leader lock taken through the pooler outlived its pod (the section "PgBouncer: an experiment").
13. **A fourth node on the laptop made the switch worse**: 33.8% errors against 20.9% on three, and WAL archive calls twice as slow (the section "A fourth node: an experiment").

## What is simplified compared with production

| In the cluster | In production |
|---|---|
| The backup store is in the same cluster, on the same laptop | Object storage in another region or account; the cluster can write there but not delete (Object Lock), so neither an accident nor a compromised cluster can destroy a backup |
| Recovery was checked once, by hand | Regular scheduled drills: recover, reconcile, measure the time. An unchecked backup is not a backup |
| Alerts on the WAL archive (`PostgresWalArchivingFailing`), on the age of the last base backup (`PostgresBackupTooOld`, 26 h) and on a failed backup (`PostgresBackupFailed`) go to one Telegram chat | The same alerts go to an on-call engineer by schedule, with escalation |
| Volumes on the laptop's disk, `fsync` 4.7 ms | NVMe, thousands of `fsync` per second |
| All instances are in one "zone", on one laptop | Instances in different availability zones |
| The services go to the database directly: PgBouncer was tried and removed, the switch is worse with it ("PgBouncer: an experiment") | A pooler when there are more connections than the database can handle; its queue is limited by how long a client waits |
| The PostgreSQL version is the operator's default | An explicit image, updated by a deliberate commit |

## How to reproduce

The switchover to `pg-3` on `agent-0` is an example from this experiment: which instance runs on which node may differ in your cluster, so check the first two commands first.

```powershell
# The cluster and the roles of the instances
kubectl -n highload get cluster pg
kubectl -n highload get pods -l cnpg.io/cluster=pg -o wide -L cnpg.io/instanceRole

$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'   # the current primary, used below

# Synchronous replication: both replicas streaming, quorum
kubectl -n highload exec $p -c postgres -- psql -U postgres -c "select application_name, state, sync_state, flush_lag from pg_stat_replication"

# What requests wait for under load
kubectl -n highload exec $p -c postgres -- psql -U postgres -At -c "select coalesce(wait_event_type,'CPU') || ':' || coalesce(wait_event,'-'), count(*) from pg_stat_activity where datname in ('payments','ledger') and state = 'active' group by 1 order by 2 desc"

# The fsync speed of the volume's disk
kubectl -n highload exec $p -c postgres -- sh -c '$(ls /usr/lib/postgresql/*/bin/pg_test_fsync) -s 2 -f /var/lib/postgresql/data/pgdata/fsync-test.out'

# In this experiment pg-3 was on agent-0, where there was no Kafka: the primary goes there. No cordons after this.
$ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
kubectl -n highload patch cluster pg --subresource=status --type=merge -p "{`"status`":{`"targetPrimary`":`"pg-3`",`"targetPrimaryTimestamp`":`"$ts`",`"phase`":`"Switchover in progress`",`"phaseReason`":`"Switching over to pg-3`"}}"

# Failure of the node with the primary, and a check for losses
$start = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss")
.\load\node-failure.ps1 -Node k3d-highload-agent-0 -Rate 100 -Log node-failure-pg-primary.log
Invoke-RestMethod http://localhost:8080/invariants
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -d payments -c "select status, count(*) from payments where created_at >= '$start' group by 1"
```

The number of payments in the database must be at least the number of successful k6 responses (`checks_succeeded`).

Backups and the drill:

```powershell
# After the cluster starts: a backup if the last one is older than a day; -MaxAgeHours 0 takes one anyway
.\deploy\backup-after-start.ps1

# The WAL archive and the last backup
kubectl -n highload get cluster pg -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.message}{"\n"}{end}'
kubectl -n highload get backups

# The drill: deleting all payments, recovery to the moment before it, moving the rows back
.\load\backup-drill.ps1 -Cleanup
```
