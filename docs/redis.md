# Redis in the cluster: three copies and Sentinel

**English** | [Русский](redis.ru.md)

The Redis of the stand holds the merchant limits of Payments.Api (a token bucket) and the counters and decisions of the antifraud. Losing them is not a disaster: when Redis is unavailable, Payments.Api switches to a local in-process limit (`LocalMerchantLimiter`), the antifraud answers 503, and the payment follows its own retry logic. That is why Redis has no persistence. But a single copy was a single point of failure: a node died together with it, and the experiment tool [load/Failover](../load/Failover) moved it away in advance every time so that it would not obscure the experiment itself.

## How it works

- **A StatefulSet of three copies, one per node** (hard anti-affinity): a master and two replicas with asynchronous replication. PodDisruptionBudget `maxUnavailable: 1`, so a drain evicts the copies one at a time.
- **A Sentinel next to each copy**, in the same pod. A master that is silent for 5 seconds is considered down if two of the three Sentinels agree. They then promote one of the replicas.
- **Clients ask Sentinel where the master is.** Payments.Api: `serviceName=mymaster` in the StackExchange.Redis connection string, and the client switches by itself after a failover. Antifraud: `ANTIFRAUD_REDIS_SENTINELS`, `redis.asyncio.sentinel`, and the master is looked up again for every new connection. In docker-compose there is still one Redis, set by `ANTIFRAUD_REDIS_URL`.
- **Names instead of IPs.** The headless Service `redis` gives the copies the names `redis-0.redis` … `redis-2.redis`. Redis and Sentinel announce themselves by these names (`replica-announce-ip`, `announce-hostnames`), because a pod's IP changes on every restart.
- **Who is the master at startup.** An init container first asks the Sentinels of the other copies. After a failover the master is the one they elected, and a returning copy joins it as a replica. If nobody answers (the whole set is starting from scratch), `redis-0` becomes the master: the StatefulSet starts it first.
- **Restricted:** not root, a read-only root filesystem, configs and replication snapshots in an `emptyDir`.

## Decisions and their cost

| Decision | Why | Cost |
|---|---|---|
| Sentinel rather than Redis Cluster | There is little data and nothing to shard; only a replacement for the master is needed | Only one master writes: writes do not scale |
| Asynchronous replication | Losing the latest increments of a limit or a counter is not dangerous | A failover loses whatever the master had not yet sent |
| No operator | Three pods and a short script are easier to understand than one more CRD | Version upgrades and topology changes are done by hand |
| Sentinel in the Redis pod | Three quorum votes without extra pods | A node takes away both a copy and its vote; a quorum of 2 out of 3 survives that |

## Experiment: master failure under load

A load of 50 payments per second for 90 s; at second 20 the master's pod (`redis-1`) was deleted.

| | |
|---|---|
| The master went down → the Sentinels agree (`odown`, quorum 2/2) | ~5 s: `down-after-milliseconds` |
| `odown` → a new master (`switch-master` to `redis-2`) | 1.8 s |
| Payments.Api clients | reconnected to the new master on their own: `Redis connection lost` → `restored`, with no disconnections after that |
| Antifraud | not a single 503 |
| Payments | 4,488 of 4,501 succeeded; the 13 errors (0.28%) are Polly timeouts of HTTP calls (300 ms) ~20 s before the failure and are unrelated to Redis |
| The returning copy | `redis-0`, after it was deleted, asked Sentinel who the master was and joined `redis-1` as a replica (`master_link_status:up`) instead of declaring itself the master |

Previously, deleting the only copy meant a minute or two without Redis while the Deployment created a pod on another node. Payments.Api got through it on the local limit, and the antifraud answered 503. Now the window is about 7 seconds, and no client noticed it.

Right after a failover the second replica keeps following the old master for a few more seconds, until Sentinel reconfigures it: until it catches up, its data is older.

## Finding: a second master after a drain

With a fourth node, a Redis copy evicted by a drain starts on the free node right away instead of waiting for its own. This is how `redis-0` moved to `agent-2-0` during the `pg-primary` experiment, and its startup asked the neighbours' Sentinels once: nobody answered, and the copy became a master next to the real one (`redis-2`). 18 seconds later the Sentinels turned it into a replica (`+convert-to-slave`), but its own Sentinel, which had started with the picture "I am the master", kept spinning on a whole core, and the WAL archive calls in the same experiment ran twice as slowly.

The neighbours were alive: nobody answers a new pod during its first seconds, as in finding 6 about PostgreSQL ([postgres-failover.md](postgres-failover.md)), until the network policies learn its address. Now the startup asks Sentinel for 30 seconds instead of making one attempt; `redis-0` appoints itself master only if nobody answered in all that time, that is, when the whole set is starting from scratch. The repeat: the first attempt failed again, the second found the master 2 seconds later, and both Sentinels used about 30m of processor.

## How to check

```powershell
kubectl -n highload get pods -l app.kubernetes.io/name=redis -o wide
kubectl -n highload exec redis-0 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
kubectl -n highload exec redis-0 -c redis -- redis-cli info replication

# Master failure under load: delete the master's pod and watch who gets elected
$m = (kubectl -n highload exec redis-0 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster)[0].Split('.')[0]
kubectl -n highload delete pod $m
kubectl -n highload exec redis-1 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
```
