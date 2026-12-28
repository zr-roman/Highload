# Kafka in the cluster: Strimzi and a broker failure

**English** | [Русский](kafka-failover.ru.md)

The cluster's Kafka moved from a single StatefulSet to a cluster of three nodes run by the Strimzi operator. The main question of the stage: what happens to the payments that have not reached the Ledger yet when the node with a broker dies. The answer, measured in six runs: **payments are not lost, and asynchronous delivery to the Ledger stops for about 20 seconds**. Getting there required finding and fixing three problems, and none of them was in Kafka itself. The PostgreSQL failure experiments are in [postgres-failover.md](postgres-failover.md), and the tool for the experiments is [load/Failover](../load/Failover).

## How it works

```
 Payments.Api ── outbox (PostgreSQL) ── OutboxRelay ──► kafka-kafka-bootstrap:9092 ──► Ledger.Service
                                        (one leader,        │
                                         advisory lock)     ├─ kafka-broker-0  (agent-1)   broker + KRaft controller
                                                            ├─ kafka-broker-1  (agent-0)   broker + KRaft controller
                                                            └─ kafka-broker-2  (server-0)  broker + KRaft controller

 payments.captured: 8 partitions × 3 replicas, min.insync.replicas 2, producer with acks=all + idempotence
```

## Decisions and why

| Decision | Why |
|---|---|
| The Strimzi operator, not our own StatefulSet | Like CloudNativePG for PostgreSQL: the operator restarts the brokers one at a time, and only if enough replicas of each partition stay in sync on the others; topics are kept as `KafkaTopic` resources in git |
| Three nodes, each both a broker and a KRaft controller | A quorum of three controllers and three replicas of a partition survive the loss of any node. Separate controllers would mean three more JVMs, which the laptop cannot fit |
| One broker per node (`podAntiAffinity: required`) | A node failure takes away one replica of a partition, never two |
| `min.insync.replicas 2` and `acks=all` in the producer | A write is confirmed only when it is on two brokers, and only after that is the outbox row deleted. With one broker down, writing continues. With two down, Kafka rejects the writes, and payments wait in the outbox. The same choice as `dataDurability: required` in PostgreSQL |
| The topic `payments.captured` is declared as a `KafkaTopic` | Its replication is recorded in git. The services still call `CreateTopics` (Ledger.Service at startup, Payments.Api before the first batch from the outbox), now with the broker's default replication factor (`-1`) instead of 1 |
| The NetworkPolicy is made by Strimzi (`networkPolicyPeers`) | Port 9092 is open to payments-api, ledger-service, the brokers themselves and the measurement pod `kafka-probe`; the ports between brokers are open to the brokers and the operator |
| Strimzi with the `restricted` provider | Otherwise the broker pods follow the baseline profile, and a namespace with Pod Security `restricted` will not let them in |

## Runs

Each time an agent node was stopped that had a broker with partition leaders and the OutboxRelay leader. The PostgreSQL primary stayed on `server-0`, so that the Kafka failure would not mix with a database failover. The load is 50 payments per second, and the node is down for 90 seconds.

| | 0: `node-failure.ps1` | 1: Failover | 2: Failover | 3: Failover |
|---|---|---|---|---|
| What was changed before the run | — | keepalive in PostgreSQL | single-copy services moved off the node, Kafka measurements in their own pod | the topic check does not hold up the outbox |
| Client errors | 57 of 7,470 (0.76%) | 5,994 of 7,500 (80%) | 57 of 7,445 (0.77%) | 67 of 7,427 (0.90%) |
| Outbox: longest wait | 115 s | 94 s | 40 s | **21 s** |
| Outbox: most rows | 5,559 | 16 | 1,864 | 928 |
| Payments in the database / successful responses | invariants hold | 1,516 / 1,506 | 7,402 / 7,388 | 7,374 / 7,360 |
| Smallest ISR | 2 | 1: a second broker crashed | 2 | 2 |

Runs 4 and 5 are not a node stop but a network cut (`--mode partition`): they are in a separate section below.

**Four nodes and two Traefik replicas.** The same failure after Traefik, Ledger.Service and antifraud got second replicas on different nodes and the cluster had a fourth node: another replica took over the outbox relay after 13 s, the smallest ISR was 2, and there were no losses, but there were 394 client errors out of 7,099 (5.6%) against 0.9%. The fourth node was removed: on one laptop it also slowed down the database switchover ([postgres-failover.md](postgres-failover.md#a-fourth-node-an-experiment)).

There were no losses in any run: the number of payments in the database is at least the number of successful responses, the Ledger invariants hold, after the node came back all partitions returned to a full ISR, and the Ledger caught up. Only the time for which delivery to the Ledger stopped varied.

**Run 0: the dead leader's lock.** Kafka worked as it should: the partition leaders changed, the ISR shrank to two, and writing did not stop. But the outbox stood still until the node came back. OutboxRelay and payment recovery work in one instance, and the leadership rests on a PostgreSQL session advisory lock. The leader pod died together with the node, but nobody closed its connection: a dead node can send neither FIN nor RST. PostgreSQL considered the session alive, and the second instance waited for the leadership for 7 minutes 20 seconds and got it only when the kubelet of the returned node killed the old container. Without the node coming back it would have waited for up to two hours, which is how long TCP keepalive waits by default in Linux. The fix is keepalive on the server side (`tcp_keepalives_idle 10`, `interval 5`, `count 3` in [postgres.yaml](../deploy/k8s/postgres.yaml)): a dead client is detected in ~25 seconds, and the session is closed together with its locks.

**Run 1: Traefik and a crashed second broker.** 80% errors with a median of 3 ms: the only Traefik replica was on the node being stopped, and the entry to the cluster disappeared with it. The outbox stood still because during the failure **broker 2**, the leader of the KRaft quorum, **restarted**. On coming back it crashed with `IllegalStateException: Cannot transition to Follower with leader 2 and epoch 1 since it matches the local node.id`: it was trying to become a follower of itself. This is the scenario described in KAFKA-16281. Until the quorum leadership moved to broker 1, only one replica was alive, and with `min.insync.replicas 2` Kafka does not accept writes with a single replica. Broker 2 crashed exactly when a Kafka measurement ended, and the measurement ran two JVMs of Kafka tools right in the broker's container, within its memory limit. The measurements were moved to a separate pod, and after that the second broker never crashed again.

**Run 2: the topic check.** Before the first batch a new outbox leader checks the topic with a `CreateTopics` request. The request went to the controller from the cached metadata, a broker on the dead node, and timed out after 5 seconds again and again: `Outbox relay failed … Local: Timed out`, a one-second pause, and again. By that time the partitions already had live leaders: according to the logs of broker 1, Kafka excluded broker 0 and reassigned its partitions 8 seconds after the stop. For 40 seconds the outbox waited for a housekeeping check that is not needed for sending.

**Run 3: after the fix.** The relay now waits for a single topic check with a 5-second timeout instead of retrying it: if there is no answer, it logs `publishing anyway` and sends the batch. If the topic really does not exist, the producer gets `UnknownTopicOrPart`, the check is armed again and creates the topic before the next attempt. In the logs of the new leader: one failed check (`Failed while waiting for controller: Local: Timed out`), sending right away, and not a single send error.

## Network cut: checking keepalive

`docker stop` is a tidy failure: the processes on the node receive a signal and close their connections, and their peers find out at once. A machine that loses power or network does not die like that: connections to it simply go silent. The mode `--mode partition` disconnects the node from the k3d network (`docker network disconnect`) without stopping it: everything on it keeps working, but not a single packet leaves or arrives, and nothing is closed. Keepalive was turned on in PostgreSQL for exactly this case.

| | Run 3: `docker stop` | Run 4: network cut | Run 5: network cut, client timeouts 10 s |
|---|---|---|---|
| The outbox leadership moved | after 6 s | **after 18 s**: keepalive closed the dead pod's session | after 19 s |
| Outbox: longest wait | 21 s | 33 s (82 s in a rerun) | **31 s** |
| Ledger lag, maximum | 59 messages | **2,578 messages** (4,040 in the rerun) | **45 messages** |
| Client errors | 0.90% | 4.92% | 2.40% |
| Payments in the database / successful responses | 7,374 / 7,360 | 7,049 / 7,014 | 7,158 / 7,125 |

**Keepalive works.** In run 0, without keepalive, the second instance got the outbox leadership only after the node came back. With keepalive it took 18 seconds of the cut: PostgreSQL got no answer to its probes, closed the session of the isolated pod and released its locks.

**The Ledger did not read for almost a minute.** The coordinator of the `ledger` group was a broker on the isolated node. The consumer sent it heartbeats and waited 45 seconds for an answer, which is the default `session.timeout.ms`, then gave up all partitions and joined the group again (`SESSTMOUT … after 45160 ms without a successful response from the group coordinator`). With `docker stop` the connection to the coordinator was closed, and the consumer looked for a new one at once. It is the same class of problem as with the outbox lock: a silent peer holds a client until the timeout. The Ledger's `session.timeout.ms` was reduced to 10 seconds, with a heartbeat every 3 seconds (`PaymentsConsumer`).

**The outbox producer waited a minute for the isolated broker.** In the rerun of run 4 the outbox waited 82 seconds, although a new outbox leader appeared after 21. The requests sent to broker 0 before the cut hung until the librdkafka timeout `socket.timeout.ms`, 60 seconds by default (`Timed out ProduceRequest in flight (after 60080ms)`), and an idempotent producer does not send new messages to a partition until the fate of those already sent is settled: otherwise the order would be broken. `OutboxRelay` waits for the whole batch, and three stuck partitions held up all the sending. Besides, the isolated broker was the KRaft controller: a new controller appeared after ~40 seconds, and only 10 seconds after that was broker 0 excluded. The producer's `socket.timeout.ms` was reduced to 10 seconds (`Program.cs`): the stuck request is canceled, the producer sends to the new leader, and idempotence prevents the retry from being written twice.

**Run 5: both timeouts reduced.** The outbox waited 31 seconds instead of 82 and emptied 13 seconds after the outbox leader changed, while the node was still isolated. The Ledger lagged by 45 messages instead of 2,578–4,040: the consumer finds a new coordinator in 10 seconds rather than 45.

**A limitation of the cluster.** After `docker network connect` the node is `Ready` again, but the network between its pods and the pods of other nodes was not restored: the broker on it did not return to the ISR, the CoreDNS replica on it did not answer the others, and DNS in the cluster worked every other time. Restarting the node's container helped: at startup k3s sets up flannel again. This is a property of k3d, not of Kubernetes, and `load/Failover` in `partition` mode now restarts the node after it is back on the network. This does not affect the results: everything the run measures happens before the node is reconnected.

## What the 21 seconds consist of

| Segment | ≈ | What can be done |
|---|---|---|
| The second instance takes the outbox leadership: it tries the lock once every 5 seconds | 6 s | Trying more often means more queries to the database from the waiting instances |
| Kafka excludes the broker and reassigns its partitions while the producer waits | ~8 s | Reduce `broker.session.timeout.ms`; on an overloaded machine Kafka will start excluding live brokers |
| One topic check with a timeout of 5 seconds | ~5 s | A timeout of 1–2 seconds, or a check when the producer starts rather than on every change of leader |

For asynchronous delivery to the Ledger this is an acceptable cost: the client does not see it, the payment is already written and confirmed, and the outbox keeps it in PostgreSQL for as long as needed.

## Findings

1. **The longest link in the recovery was a housekeeping operation, not Kafka.** Kafka switched the partitions in 8 seconds. The topic check on a change of the outbox leader depended on one specific broker and held up sending for 40 seconds, although the sending itself did not depend on that broker.
2. **A dead node does not close connections.** Session locks, connection holders, sessions: everything that rests on a TCP connection outlives the client until keepalive. This was not visible in the PostgreSQL experiments: there all connections broke together with the primary.
3. **Run measurement tools in a separate container, not in the one being measured.** Kafka tools are JVMs: started in the broker's container, they share its memory limit. The first run of the tool brought a broker down, and the failure of one node turned into the failure of two brokers.
4. **Single-copy services spread over the nodes.** Before the earlier experiments Traefik and other single-copy services were moved to `server-0` by hand, but after restarts they ended up on agent nodes again. Now [load/Failover](../load/Failover) itself moves them off the node to be stopped before a run.
5. **`docker stop` is a tidy failure.** In runs 1–3 the outbox leadership moved in 1–6 seconds: when a node's container is stopped, the pods receive a signal and close their connections themselves. Keepalive was checked separately, with a network cut: the leadership moved in 18 seconds (the section "Network cut").
6. **A KRaft error on restarting the quorum leader.** A broker that had been the quorum leader kept crashing after a restart until another one took the leadership. It did not show up by itself, only together with a broker restart during the failure of another one.
7. **A silent peer holds a client for its whole timeout, and Kafka clients have long timeouts.** For the group coordinator it is `session.timeout.ms`, 45 seconds by default; for a producer request it is `socket.timeout.ms`, 60 seconds. With `docker stop` they are not visible: the connections are closed at once. With a network cut they were what set the downtime; reducing both to 10 seconds removed almost a minute of it (82 → 31 s for the outbox, 4,040 → 45 messages for the Ledger).

## What is simplified compared with production

| In the cluster | In production |
|---|---|
| The broker and the KRaft controller in one process | A separate pool of controllers: restarting a broker does not touch the quorum |
| Three nodes on one laptop | Brokers in different availability zones, `rack` in Strimzi and rack-aware replica placement |
| A listener without encryption and authentication | TLS and SCRAM or mTLS, users as `KafkaUser` |
| Volumes on the node's disk, retention of 1 hour and 64 MB per partition | Network or local NVMe disks, retention according to business requirements |
| The experiments are a node stop and a network cut | Also a hung disk, partial packet loss, a broker restart under load |
| After a network cut the node has to be restarted: in k3d the pod network does not recover by itself | In a real cluster a node that is back on the network simply keeps working |

## How to reproduce

```powershell
# The Kafka cluster, the topic and the distribution of leaders
kubectl -n highload get kafka,kafkanodepool,kafkatopic
kubectl -n highload get pods -l strimzi.io/cluster=kafka -o wide
kubectl -n highload exec kafka-broker-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic payments.captured
kubectl -n highload exec kafka-broker-0 -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status

# Failure of the node with a broker and the outbox leader: preparing the cluster, measurements, checks, a report in load/reports/failover-<time>/
dotnet run --project load\Failover -c Release -- --node agent-1 --rate 50

# The same, but a network cut: the node works, the connections to it are silent
dotnet run --project load\Failover -c Release -- --mode partition --node agent-1 --rate 50
```

The tool's checks: the Ledger invariants, at least as many payments in the database as successful responses, the platform recovered, the outbox moved to another replica while the node was down, Kafka kept writing with two brokers, other brokers did not restart. If any broker restarts, its last log is saved next to the report.
