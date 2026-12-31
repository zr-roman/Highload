# Redis in the cluster: three instances and Sentinel

**English** | [Русский](redis.ru.md)

Redis holds the per-merchant rate limits of Payments.Api (a token bucket) and the counters and decisions of the antifraud service. Losing them does not break payments: when Redis is unavailable, Payments.Api switches to a local in-process limit (`LocalMerchantLimiter`), the antifraud service answers 503, and the payment follows its own retry logic. If a stored decision is lost, a repeated check may answer differently, so the saga writes a denial to PostgreSQL before it sends the void ([Decisions](decisions.md)). That is why Redis has no persistence. But a single instance was a single point of failure: a node died together with it, and the experiment tool [load/Failover](../load/Failover) moved it away in advance every time so that it would not obscure the experiment itself.

## How it works

- **A StatefulSet of three instances, one per node** (hard anti-affinity): a master and two replicas with asynchronous replication. PodDisruptionBudget `maxUnavailable: 1`, so a drain evicts the instances one at a time.
- **A Sentinel next to each instance**, in the same pod. A master that does not respond for 5 seconds is considered down if two of the three Sentinels agree. They then promote one of the replicas.
- **Clients ask Sentinel where the master is.** Payments.Api: `serviceName=mymaster` in the StackExchange.Redis connection string, and the client switches by itself after a failover. Antifraud: `ANTIFRAUD_REDIS_SENTINELS`, `redis.asyncio.sentinel`, and the master is looked up again for every new connection. In docker-compose there is still one Redis, set by `ANTIFRAUD_REDIS_URL`.
- **Names instead of IPs.** The headless Service `redis` gives the instances the names `redis-0.redis` … `redis-2.redis`. Redis and Sentinel announce themselves by these names (`replica-announce-ip`, `announce-hostnames`), because a pod's IP changes on every restart.
- **Who is the master at startup.** An init container first asks the Sentinels of the other instances. After a failover the master is the one they elected, and a returning instance joins it as a replica. If nobody answers (the whole set is starting from scratch), `redis-0` becomes the master: the StatefulSet starts it first.
- **Restricted:** not root, a read-only root filesystem, configs and replication snapshots in an `emptyDir`.

## Decisions and their cost

| Decision | Why | Cost |
|---|---|---|
| Sentinel rather than Redis Cluster | There is little data and nothing to shard; only a replacement for the master is needed | Only one master writes: writes do not scale |
| Asynchronous replication | Losing the latest increments of a limit or a counter, or an antifraud decision, is not dangerous: a denial is already in PostgreSQL by the time of the void | A failover loses whatever the master had not yet sent |
| No operator | Three pods and a short script are easier to understand than one more CRD | Version upgrades and topology changes are done by hand |
| Sentinel in the Redis pod | Three quorum votes without extra pods | A node takes away both an instance and its vote; a quorum of 2 out of 3 survives that |

## Memory

Almost all the memory goes to the keys of the antifraud service. Measured on 30 Dec 2026 on Redis 7.0.15 on Linux, 1 million keys of each kind:

| Key | Bytes per key | Lives | At 50 checks per second | At 500 |
|---|---|---|---|---|
| `af:decision:*` | 289 | 1 hour | 52 MB | 520 MB |
| `af:counted:*` | 145 | 1 hour | 26 MB | 261 MB |
| `af:velocity:*` | 113 | 1 hour | up to 20 MB | up to 203 MB |

The upper bound for the counters is one merchant per payment. The memory for a rate is calculated: bytes per key × rate × 3600.

The same day the three keys were written together on the cluster's version, 8.12, with its limits (`load/redis-memory.ps1`, Docker on a cloud machine, an hour of payments at each rate):

| Checks per second | Payments | Redis data | Redis process | Keys dropped |
|---|---|---|---|---|
| 50 | 180,000 | 90 MB | 104 MB | 0 |
| 100 | 360,000 | 179 MB | 203 MB | 0 |
| 200 | 720,000 | 192 MB | 212 MB | 853,371 |

An hour written at once contains no expired keys. Under a constant load Redis removes them late, and they take memory for a while longer. On 31 Dec 2026 the same script was run with `-Steady`: the hour squeezed into a minute (60 times the rate, a 60th of the TTL), 2.5 minutes per rate, Redis 8.12, the same machine:

| Checks per second | Reached | Peak of the data | Peak of the process | Keys above the live ones | Keys dropped |
|---|---|---|---|---|---|
| 50 | 50.0 | 106 MB | 120 MB | 39% | 0 |
| 65 | 64.9 | 137 MB | 153 MB | 41% | 0 |
| 70 | 69.9 | 180 MB | 193 MB | 44% | 0 |
| 75, two runs | 74.9 | 188 and 189 MB | 200 and 201 MB | 44 and 45% | 0 |
| 100 | 99.9 | 193 MB | 212 MB | — | 1,343,057 |

Once Redis drops keys at the limit, the number of keys no longer tells how many of them have expired, hence the dash (`N/A` in the script).

The squeeze overstates the effect: keys expire 60 times faster than in the cluster. At the real rate, 100 per second with a TTL of an hour, the surplus reached 9% in 6 minutes and was still growing; where it stops was not measured.

- **Decisions used to live for a day.** At a constant 50 checks per second that is about 1.2 GB, and by calculation the pod's 256 MB would run out in about 4.5 hours. This was not reproduced in the cluster.
- **The limit is `maxmemory 192mb`** with a pod limit of 256 MB: the rest is for the overhead of the process. The limit is enough for about 75 checks per second held constantly, and that is the very edge: about 4 MB were left. With the hour squeezed 180 times instead of 60 (`-TtlSeconds 1200 -Rates 225`, the same number of live keys) expired keys pile up faster, 49% above the live ones, and Redis dropped 23,388 keys. The cluster is not squeezed at all, so its margin should be larger. At 100 the live keys alone still fit, but not together with the expired ones.
- **Above that Redis drops the keys unused for longest** (`volatile-lru`). At 200 per second there were no write errors. In a separate trial on 7.0.15 with 600,000 payments the fresh counters and the rate limits survived. `volatile-ttl` dropped them: they expire first. A dropped counter gives a merchant up to one more limit for its minute ([limitations](limitations.md)).
- **What watches it.** An exporter in the pod of each instance (`redis_exporter`), three panels on the dashboard «Highload · Устойчивость» (Resilience), and two warnings: `RedisEvictingKeys`, when keys have been dropped for 10 minutes, and `RedisMetricsUnavailable`, when fewer than three instances have reported their metrics for 5 minutes. A drop is not a failure in itself: the oldest keys go first, often already expired. There is no alert on the percentage of memory, it would repeat the first one.
- **Checks repeated after a drop are not counted.** The decision and the mark usually go together, and then the antifraud service cannot tell such a payment from a new one. Look at the dropped keys together with the age of payments in `authorized`.
- **In docker-compose there is no limit:** the load matrix runs there at higher rates.

To repeat the measurement on 8.12 (needs Docker, does not touch the stand):

```powershell
powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1
powershell -ExecutionPolicy Bypass -File load\redis-memory.ps1 -Steady -Rates "50,65,70,75,100"
```

## Experiment: master failure under load

A load of 50 payments per second for 90 s; at second 20 the master's pod (`redis-1`) was deleted.

| | |
|---|---|
| The master went down → the Sentinels agree (`odown`, quorum 2/2) | ~5 s: `down-after-milliseconds` |
| `odown` → a new master (`switch-master` to `redis-2`) | 1.8 s |
| Payments.Api clients | reconnected to the new master on their own: `Redis connection lost` → `restored`, with no disconnections after that |
| Antifraud | not a single 503 |
| Payments | 4,488 of 4,501 succeeded; the 13 errors (0.29%) are Polly timeouts of HTTP calls (300 ms) ~20 s before the failure and are unrelated to Redis |
| A returning instance (a separate check) | `redis-0`, after it was deleted, asked Sentinel who the master was and joined `redis-1` as a replica (`master_link_status:up`) instead of declaring itself the master |

Previously, deleting the only instance meant a minute or two without Redis while the Deployment created a pod on another node. Payments.Api got through it on the local limit, and the antifraud service answered 503. Now the window is about 7 seconds, and no client noticed it.

Right after a failover the second replica keeps following the old master for a few more seconds, until Sentinel reconfigures it: until it catches up, its data is older.

## Finding: a second master after a drain

With a fourth node, a Redis instance evicted by a drain starts on the free node right away instead of waiting for its own. This is how `redis-0` moved to `agent-2-0` during the `pg-primary` experiment, and its startup asked the Sentinels of the other instances once: nobody answered, and the instance became a master next to the real one (`redis-2`). 18 seconds later the Sentinels turned it into a replica (`+convert-to-slave`), but its own Sentinel, which had started with the state "I am the master", kept using a whole core, and the WAL archive calls in the same experiment ran twice as slowly.

The other instances were alive: nobody answers a new pod during its first seconds, as in finding 6 about PostgreSQL ([postgres-failover.md](postgres-failover.md)), until the network policies learn its address. Now the startup asks Sentinel for 30 seconds instead of making one attempt; `redis-0` appoints itself master only if nobody answered in all that time, that is, when the whole set is starting from scratch. In the repeated run the first attempt failed again, the second found the master 2 seconds later, and both Sentinels used about 30 millicores of CPU.

## How to check

```powershell
kubectl -n highload get pods -l app.kubernetes.io/name=redis -o wide
kubectl -n highload exec redis-0 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
kubectl -n highload exec redis-0 -c redis -- redis-cli info replication
kubectl -n highload exec redis-0 -c redis -- redis-cli info memory   # maxmemory, used_memory; the same on each instance
kubectl -n highload exec redis-0 -c redis -- redis-cli info stats    # evicted_keys: grows on the master

# Master failure under load: delete the master's pod and watch who gets elected
$m = (kubectl -n highload exec redis-0 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster)[0].Split('.')[0]
kubectl -n highload delete pod $m
$other = @('redis-0', 'redis-1', 'redis-2') | Where-Object { $_ -ne $m } | Select-Object -First 1   # any instance that was not deleted
kubectl -n highload exec $other -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
```
