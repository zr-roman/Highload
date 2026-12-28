# Profile of the webhook queue lock

**English** | [Русский](webhook-lock-profile.ru.md)

`webhook-lock-profile.ps1` runs the isolated synthetic profile from backlog 14 on Windows and k3d. It creates a temporary namespace with a dedicated PostgreSQL 17 instance, an HTTP receiver, a generator and one or two Pods with separate `Runner` processes. The database and the webhook service of the running platform are not used. Connections are allowed only between the Pods of the temporary namespace; all Pods run on the specified node.

By default there are three paired runs with one and with two replicas, each with the baseline profile and a profile with 100,000 pending deliveries to a hot receiver. Each run lasts five minutes, and the ordinary flow is 5 synthetic deliveries/s. The order of the baseline and hot scenarios alternates. A full series takes at least an hour, not counting preparation and cleanup. Drive C: and the project's drive need at least 3 GiB of free space; the tool stops if the reserve drops below that.

The generator writes synthetic deliveries straight into the test PostgreSQL instance, without the Payments API and Kafka. The test HTTP receiver returns HTTP 204 for ordinary merchants and holds the hot merchant's request until the timeout. In this series the breaker threshold is deliberately raised to 100,000 so that the hot address stays busy: this is a profile of contention for the queue, not a check of the standard breaker policy. The real `claim`, send and `finish` methods are used; the test receiver does not check signatures. The dedicated PostgreSQL instance runs without a synchronous replica, and all Pods share the resources of the node and the laptop: the conclusions are limited to this setup and are not a measurement of the running Deployment.

You need `kubectl`, access to k3d, Go and the `postgres:17-alpine` image already available on the chosen node. The temporary namespace must not exist beforehand. The profile deliberately creates and deletes only its own namespace and synthetic schemas.

```powershell
cd E:\Projects\Highload
pwsh -NoProfile -ExecutionPolicy Bypass -File load/webhook-lock-profile.ps1
```

The results are saved in `load/reports/webhook-lock-profile-<UTC>`: the raw measurements of each process, the state of the queue, the reconciliation of final statuses, the resources of Pods and nodes, the parameters, the version and the hashes of the input files. A comparison of 100 new `pgx.Connect` calls with getting a warm connection from the pool is run separately. This is a separate microbenchmark, not part of every `claim`.

```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File load/summarize-webhook-lock-profile.ps1 -ReportDirectory 'E:\Projects\Highload\load\reports\webhook-lock-profile-<UTC>'
```

For each run, the summary pools the samples of all replicas for the `claim`, `finish`, advisory lock call and connection acquisition times, and calculates each p99 from the pooled samples. The lock call time is measured by the client and includes the network exchange and PostgreSQL planning. In addition, the isolated PostgreSQL writes the duration of every SQL statement to a temporary file without rotation: `server_lock_p99_ms` excludes the network exchange but includes execution of the statement and planning on the server, so it is not a pure measurement of the lock wait. Compare the numbers of server and client samples: with an incomplete log the server p99 is not valid. Full logging itself adds load and takes up space; it is not enabled in the PostgreSQL of the running platform. The script monitors free space while it runs.

Before drawing a conclusion, check that the planned number of events was created, that there are no errors, that the hot address is busy in the control samples, and that the queue of ordinary merchants does not grow steadily in the second half of each run. The summary sets `valid_measurements` only if the technical checks pass and the deliveries reconcile fully; this is a necessary condition but not a sufficient one. The resources and the queue dynamics should be reviewed as well. Lost generator ticks, errors or a receiver that is not working make the corresponding run invalid.

For a short check of the tool, `-Seconds 20 -Repeats 1 -Rate 3` is acceptable; it does not confirm the backlog criteria. `-Node` selects a node with a local PostgreSQL image, and `-Namespace` sets the name of the temporary namespace. On a normal finish or an error the script deletes the namespace it created; after a forced stop, check its state and delete only the namespace of that run. Raw reports are excluded from Git.

To repeat an invalid pair, use `-ReplicaCount 1 -Repeats 1` or `-ReplicaCount 2 -Repeats 1`. The `-ReverseOrder` switch starts the pair with the hot scenario; `-Profile hot` or `-Profile base` selects only one scenario and does not replace a paired comparison.

[Results of the 19 December series](../docs/webhook-lock-profile-results.md).
