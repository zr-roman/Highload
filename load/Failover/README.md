# Failover: a node failure drill

**English** | [Русский](README.ru.md)

Failover runs a drill in the Kubernetes cluster `k3d-highload`: it prepares the placement of components, starts a flow of test payments, takes an agent node out of service and watches the platform recover. After the load it checks the state of Kafka, the outbox and the Ledger and that confirmed payments are intact, and then creates a report.

The tool is intended for a **separate test environment**, not for a production payment system. It creates payments and postings, moves pods and may switch over the PostgreSQL primary. These records and placement changes remain after the drill. The report shows the results of a specific run and does not prove the absence of losses under all possible failures. The loss check compares the *number* of payments in the database with the number of successful k6 responses, not their identifiers: payments written while the response was lost on the client side may hide the loss of another payment.

Earlier PostgreSQL experiments are described in [docs/postgres-failover.md](../../docs/postgres-failover.md), and the setup of the cluster is in [deploy/k8s/README.md](../../deploy/k8s/README.md).

## Before running

- You need the .NET 10 SDK, Docker Desktop with a running Linux Engine, `kubectl`, `git` and a locally installed `k6` in `PATH`. `git` is needed for the commit in the report: the run will not start without it.
- Run the tool from the **repository root**: it looks for `load/payments.js` (the k6 scenario) and writes reports to `load/reports/`.
- You need a running and healthy **`k3d-highload`** cluster with the project's services, Kafka (Strimzi), CloudNativePG and Traefik deployed and the application available at `http://localhost:8080`. The tool accesses the `highload` namespace, as well as `kube-system` (Traefik, metrics-server, port-forward) and `cnpg-system` (the operator's logs); the server node holds the control components and is not a target of the drill.
- The tool relies on the following setup of the cluster:
  - a Kafka cluster `kafka` with a broker pool `broker` of 3 brokers, the topic `payments.captured` with 8 partitions, `min.insync.replicas=2`;
  - a CloudNativePG cluster named `pg`;
  - at least two Payments.Api replicas;
  - `networkPolicyPeers` in `deploy/k8s/kafka.yaml` allows a pod with the label `app.kubernetes.io/name=kafka-probe`;
  - for the `pg-primary` scenario, preferably the Barman Cloud plugin: its logs go into the report.
- Make sure that the current `kubectl` context is `k3d-highload`. **The tool does not check or switch the context:** `cordon`, `delete` and `drain` run in the current `kubectl` context, while `docker stop` and other Docker commands apply to the node `k3d-highload-<N>`. With a wrong context the changes will affect another cluster.
- The chosen agent node must have a Kafka broker, in both scenarios. For `pg-primary` it must also have a PostgreSQL instance. Before the run all nodes must be `Ready` and not cordoned. Before the failure the tool also checks that the `pg` cluster has become healthy (waiting up to 3 minutes), that Kafka has no under-replicated partitions, and that the outbox backlog and the Ledger consumer lag are each at most 100 messages. Otherwise it stops with a message.
- During the experiment do not run another load and do not change the configuration of the cluster. Check the free space for payments, the database and reports. The tool opens the local port `9100` for Traefik metrics; it must be free.

Commands for the initial check:

The commands are run from the repository root (`E:\Projects\Highload` in the examples):

```powershell
cd E:\Projects\Highload
kubectl config current-context
kubectl get nodes
kubectl -n highload get pods
k3d cluster list
k6 version
git --version
```

## Effect in the cluster and recovery

During the preparation Failover may run `cordon` and `uncordon`, delete pods so that Kubernetes recreates them, and switch over the PostgreSQL primary. Single instances and surplus replicas of services are moved off the chosen node: Traefik, metrics-server, ledger-service, bank-emulator, antifraud, otel-collector; in addition, Payments.Api replicas are restarted so that one of them ends up on the node. Moving Traefik briefly interrupts access to `http://localhost:8080`. The placement of components after the drill will not necessarily be the same as before it. For its Kafka queries the tool **deletes an existing `kafka-probe` pod in the `highload` namespace**, creates its own pod with the same name and deletes it afterwards. Do not use this pod for another task, and do not run several instances of Failover at once.

During the failure some requests may end with an error; if the database stops, payment intake may be interrupted as well. The `drain` mode evicts pods and uses `--delete-emptydir-data`, so data in temporary `emptyDir` volumes may be deleted. In the `partition` mode, after the network connection is restored, the tool additionally restarts the node's Docker container to restore the k3s pod network.

When the failure phase finishes normally, the tool tries to bring the node back: start the container, connect the network or remove the cordon, depending on the mode. The first Ctrl+C requests a stop; if it comes during the wait after the failure, the tool still tries to bring the node back. If the run is interrupted while the node is being stopped or during `kubectl drain`, or if the process ends with an error (for example, k6 crashed in the middle of the failure), the node may remain stopped, isolated or cordoned. A second Ctrl+C may end the process immediately. A computer crash, a forced stop or an error of the recovery command can also leave the cluster in a changed state: **check the cluster after any interruption**.

```powershell
kubectl config current-context
kubectl get nodes
kubectl -n highload get pods
kubectl -n highload get cluster pg
k3d cluster list
```

If the node remains stopped, isolated or cordoned, first find out its actual state and the drill mode, then restore it with the corresponding operation. If the preparation was interrupted, also check whether other nodes are still cordoned and whether the `kafka-probe` pod remains.

| Mode | State of the node | Recovery |
|---|---|---|
| `stop` | the container is stopped | `docker start k3d-highload-<N>` |
| `partition` | disconnected from the Docker network | connect the container to the k3d network (`docker network connect`, with the previous IP if possible) and restart it: `docker restart k3d-highload-<N>` |
| `drain` | cordoned | `kubectl uncordon k3d-highload-<N>` |

Do not repeat the drill until the cluster has been restored.

## Running

Help that does not start the drill (`-h` works too; only as the sole argument):

```powershell
cd E:\Projects\Highload
dotnet run --project load\Failover -c Release -- --help
```

By default the tool tests the failure of the Kafka broker on `agent-1` by stopping the node's Docker container:

```powershell
dotnet run --project load\Failover -c Release
```

Examples of other variants:

```powershell
dotnet run --project load\Failover -c Release -- --scenario kafka-broker --node agent-0 --rate 50
dotnet run --project load\Failover -c Release -- --scenario pg-primary --mode drain --node agent-1 --rate 50
dotnet run --project load\Failover -c Release -- --scenario kafka-broker --mode partition --node agent-1
```

## Scenarios and modes

| Parameter | Value | What is tested |
|---|---|---|
| `--scenario` | `kafka-broker` | Failure of a node with a Kafka broker and the outbox publishing leader; the PostgreSQL primary is moved off this node before the drill. Used by default. |
| `--scenario` | `pg-primary` | Failure of the node with the PostgreSQL primary, and promotion of a replica under load. |
| `--mode` | `stop` | Stop the node's Docker container; the processes end and the connections close. The default mode. |
| `--mode` | `partition` | Disconnect the node from the Docker network while its processes keep running, then connect and restart the node. |
| `--mode` | `drain` | Run `kubectl drain` for planned maintenance and then `uncordon`. |

The other parameters (numeric values must be positive integers):

| Parameter | Purpose |
|---|---|
| `--node N` | The agent node, for example `agent-0`, `agent-1` or `agent-2-0`; `agent-1` by default. The corresponding container name is `k3d-highload-<N>`. |
| `--rate R` | The target rate of test payments per second; `50` by default. |
| `--before S` | The load time before the failure starts; `30` seconds by default. |
| `--down S` | The planned downtime of the node; `90` seconds by default. In the `drain` mode it also sets the eviction timeout. |
| `--load S` | The total duration of the load; `150` seconds by default. `--before + --down` must be strictly less than `--load`. |
| `--settle S` | The maximum wait for recovery after the load before the final checks; `180` seconds by default. |
| `--pre-checkpoint` | Run a `CHECKPOINT` on the PostgreSQL primary before the failure and measure its duration. |

Preparing the placement and recovery after the load add time to the given `--load` and `--settle`. See the report for the actual times of events.

## Report

When the run finishes, `load/reports/failover-<date-time>/report.md` is created. It contains the parameters and the placement of components, the timeline of the failure, the peaks of the outbox and of the Ledger lag, the k6 results, the Traefik retry counters and the checks. Next to it are `samples.csv`, the k6 log (`k6.txt`), its summary (`k6.json`) and the log of the Traefik port-forward (`traefik-port-forward.txt`). The PostgreSQL scenario adds the switchover logs: `cnpg-operator.log`, `postgres.log`, `barman-cloud.log`, `payments-api.log` and their summary by time, `switchover.md`. If a Kafka broker other than the stopped one restarted, its previous log is saved as `kafka-broker-<N>-previous.log`. The `load/reports/` directory is excluded from Git.

### Checks

At the end of the run the tool prints `ok` or `FAIL` lines to the console and writes the same checks to the report:

| Check | Meaning |
|---|---|
| Ledger invariants | the Ledger's `/invariants` reports that all payments are balanced and the accounts add up |
| no confirmed payment was lost (a check by count) | the database has at least as many payments as there were successful k6 responses (the count is compared, not the identifiers) |
| the platform recovered | within `--settle` the node is `Ready`, the outbox is empty, there are no under-replicated partitions and the Ledger lag is 0 |
| the PostgreSQL primary switched over while the node was down | `pg-primary` only: another replica became the primary before the node came back |
| the outbox moved to another replica while the node was down | `kafka-broker` only: another Payments.Api replica took the leadership while the node was unavailable |
| Kafka kept writing with two brokers | `kafka-broker` only: the ISR was at least 2 in every sample during the failure. This is the condition for accepting writes, the writes themselves are not checked; without answers from Kafka the check fails |
| other brokers did not restart | only the broker on the stopped node restarted |

Exit codes: `0` means all checks passed, `1` an error or failed checks (the report is still created if the run got as far as producing it), `130` a stop with Ctrl+C.

A k6 threshold may be broken during a deliberate failure; by itself this does not mean that the tool failed to get data. Look at the errors and dropped iterations together with the final checks. If the run was interrupted or failed before the report was produced, there may be no finished `report.md`: in that case check the console, the available logs and the state of the cluster.
