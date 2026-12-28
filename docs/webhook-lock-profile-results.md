# Backlog 14: results of the lock profile

**English** | [Русский](webhook-lock-profile-results.ru.md)

19 December 2026, k3d on the laptop. The base revision is b50d2092396540df0f94f02f22f630964bb1c6d9, and the measurement tool was in the working tree. The parameters and SHA256 are kept in the raw reports.

## Method

Three runs of each combination of one or two replicas with the baseline and hot profiles. Each run lasted 300 s. The generator fed 5 synthetic deliveries/s for 10 ordinary merchants. The hot profile also included a backlog of 100,000 pending deliveries for one busy URL. The receiver held the request until the timeout, and the breaker threshold was raised to preserve the load. The replicas ran as separate processes in one Pod, with a dedicated PostgreSQL instance. The services and the generator shared the laptop's resources. Kafka and the Payments API are not part of the profile.

The original series: `webhook-lock-profile-20261218-225419` (one replica), `webhook-lock-profile-20261219-090926` (two). The reruns: `webhook-lock-profile-20261219-094917` and `webhook-lock-profile-20261219-100011`. The reports are in the load/reports directory, which Git ignores. Invalid attempts with generator drops were kept and excluded from the table. The original generator lost ticks while polling the queue; this was fixed before the reruns. Comparisons with the reruns are not strictly simultaneous pairs.

## Results

The values in the table are p99 latencies in ms. SQL lock is the execution time of the statement on the server, including planning and execution; the client lock includes the network exchange. Neither measures the lock wait alone.

| Replicas | Profile | Run | SQL lock | Client lock | claim | finish | pool |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | baseline | 1 | 50.55 | 52.31 | 66.19 | 70.33 | 0.71 |
| 1 | baseline | 2 | 65.84 | 68.38 | 90.56 | 95.67 | 0.79 |
| 1 | baseline | 3 | 64.02 | 66.83 | 87.48 | 97.84 | 0.74 |
| 1 | hot | 1 | 27.69 | 29.21 | 57.55 | 42.93 | 0.72 |
| 1 | hot | 2, rerun | 49.38 | 49.96 | 75.85 | 104.71 | 0.76 |
| 1 | hot | 3 | 37.82 | 39.54 | 67.45 | 63.58 | 0.75 |
| 2 | baseline | 1 | 68.91 | 69.31 | 73.41 | 86.80 | 0.76 |
| 2 | baseline | 2 | 48.75 | 49.25 | 54.16 | 58.80 | 0.77 |
| 2 | baseline | 3 | 58.88 | 59.57 | 67.99 | 64.23 | 0.73 |
| 2 | hot | 1 | 42.12 | 42.48 | 48.16 | 48.73 | 0.74 |
| 2 | hot | 2, rerun | 51.71 | 52.02 | 63.72 | 68.23 | 0.69 |
| 2 | hot | 3, rerun | 48.82 | 49.53 | 58.45 | 61.35 | 0.72 |

Every accepted run created and delivered 1500 ordinary events without errors, and the hot URL was busy in all 42 snapshots. In the second half of the accepted runs, the number of ready ordinary deliveries in the snapshots did not exceed 5, and their age was about 0.82 s. The input and output rates were about 5/s. A separate connection microbenchmark of 100 connections gave a p50/p99 of 12.25/21.23 ms for pgx.Connect and 0.004/0.007 ms for getting a warm connection from the pool.

No steady growth of the ordinary queue was observed in the snapshots. The preliminary threshold of a lock wait p99 ≤ 50 ms is not confirmed. Even the server-side duration of the statement exceeded 50 ms in places, but it does not separate out the wait. Logging all SQL adds load, and PostgreSQL has no synchronous replicas. Keep the global lock until a separate decision. The next step is to measure the wait itself on the server and, if needed, to check leasing of receiver slots with concurrency tests. An experiment with synchronous_commit=off is not justified by this data.

## Series of 21 December: the laptop criterion

The series ran on 20 Dec 2026, 22:05–23:09 UTC (the night of 21 December local time), on k3d on an HP laptop (i5-8250U, 4 physical cores, 24 GB), revision 7269f49. The command is `pwsh -NoProfile -ExecutionPolicy Bypass -File load/webhook-lock-profile.ps1` with the default parameters: 3 runs of 300 s, 5 ordinary deliveries/s, one and two replicas, with the baseline and hot profiles alternating. The raw data is in `load/reports/webhook-lock-profile-20261220-220521`, and the summary is made by `load/summarize-webhook-lock-profile.ps1`.

The criterion from [backlog 14](backlog.md#14-the-webhook-queue-lock-and-a-hot-receiver): the median p99 of the lock wait with a hot receiver is at most twice the baseline, and the queue of ready deliveries of ordinary merchants does not grow in the second half of the run.

| Replicas | Profile | SQL lock, p99 per run | SQL lock, median p99 | Client lock, median p99 | Claim, median p99 | Finish, median p99 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 1 | baseline | 40.99 / 31.44 / 34.90 | 34.90 | 35.48 | 45.71 | 47.71 |
| 1 | hot | 23.28 / 22.37 / 21.36 | 22.37 | 22.99 | 33.20 | 33.18 |
| 2 | baseline | 48.16 / 54.59 / 44.69 | 48.16 | 48.50 | 53.41 | 57.95 |
| 2 | hot | 42.48 / 47.02 / 46.34 | 46.34 | 46.74 | 50.59 | 56.87 |

The values are in ms. The hot/baseline ratio of medians for the server-side lock is 0.64 on one replica and 0.96 on two, with a threshold of 2.0.

Checks of the runs. All 12 runs are marked `valid_measurements`: 1500 ordinary events created and delivered in each, 0 dropped generator ticks (the equivalent of `dropped_iterations` is 0%), 0 worker errors, and a complete server log (the numbers of server and client lock samples match). The hot URL is busy in all 42 snapshots of every hot run, with 61 expected timeouts to the hot receiver per run. The output rate is 4.98–5.00/s with an input of 5/s. In the second half of the runs there are on average 2.4–3.3 ready ordinary deliveries against 2.5–3.5 in the first, a maximum of 5 in all runs, and the age of the oldest is at most 0.82 s: there is no growth. Getting a connection from the pool has a p99 of 0.60–0.75 ms. A microbenchmark of 100 connections: `pgx.Connect` takes about 10–22 ms against 3–16 µs for a warm pool.

**Conclusion: with a hot receiver, the p99 duration of the lock statement stayed within the 2× threshold** on one and on two replicas (0.64× and 0.96×), and the queue stayed stable. The criterion is about the lock wait, which was not measured separately, so for the wait itself the ratio remains unknown. On one replica the duration was lower with a hot receiver than in the baseline. A possible reason is that a hot delivery holds one sending slot until the timeout, so `claim`/`finish` run less often (4% fewer server lock samples than in the baseline); this is a hypothesis and was not checked separately. The numbers agree with the series of 19 December.

Limitations of the test setup and the method:

- This is not the pure lock wait. `server_lock_p99_ms` is the duration of the SQL statement on the server (the wait plus execution and planning). The "twice" comparison was made on this value; it bounds the wait from above but does not prove the ratio of the waits themselves.
- A synthetic profile: the generator writes to a separate PostgreSQL 17 without a synchronous replica, without the Payments API and Kafka, and the breaker threshold is raised to 100,000. `/invariants` does not apply to this profile; the integrity check is the reconciliation of 1500/1500 deliveries.
- All Pods of the profile were on the node `k3d-highload-agent-0`, with the whole `highload` platform running alongside (the antifraud service was in CrashLoopBackOff after the Docker restart). The k3d nodes used about 1.6 cores in total out of 8 logical ones during the runs; the generator was not overloaded (the maximum schedule delay is milliseconds).
- Logging all SQL adds load; the Docker disk image grew by about 4 GB on drive C over the series.
- Before the series Docker Desktop updated itself to 29.10.2 and restarted; the series was started after the cluster had recovered.
- The absolute threshold of 50 ms was not checked here: it was moved to the [cloud VM](backlog.md#final-measurements-on-a-cloud-vm). For reference, the median p99 of the statement is 22–48 ms.