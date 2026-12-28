# Stage 4. Comparing HTTP and gRPC for the antifraud service

**English** | [Русский](antifraud-grpc-plan.ru.md)

An addition to the plan of 3 Dec 2026. The implementation appeared before the plan, in commit `5b5a40b` of 2 Dec 2026. HTTP/JSON remains the default mode. [The first series](load-testing.md#http-and-grpc-compared-in-the-antifraud-service) is complete. Changing the transport is not justified.

**The question of the experiment.** At the same request rate and with the same time budget, does Payments.Api get more antifraud decisions over gRPC? In the [cluster, over HTTP/1.1](load-testing.md#stage-4-the-antifraud-service-in-the-payment-path-in-the-kubernetes-cluster), time was spent on new connections after timeouts. We check whether canceling a single HTTP/2 stream helps and how CPU usage changes. A comparison of the two implementations shows their combined effect, including the message format and the server library.

## Tasks

The statuses are as of 3–5 Dec 2026. Later runs are in the dated sections below.

1. **Done. Add a second transport.** [GrpcAntifraud](../src/Payments.Api/Antifraud/GrpcAntifraud.cs) and the [Python handler](../src/antifraud-service/antifraud/grpc_service.py) use a [shared contract](../src/antifraud-service/antifraud/antifraud_v1.proto). The mode is chosen at startup through `Antifraud:Mode`. [Running both handlers](../src/antifraud-service/README.md#checking-over-grpc).
2. **Done. Compatibility of the transports.** [AntifraudTransportTests](../tests/Payments.Api.Tests/Payments/AntifraudTransportTests.cs) runs the saga with the real C# clients, the Python service, PostgreSQL and Redis. For HTTP and gRPC it checks a payment being captured, an authorization being canceled at the test bank, a Redis pause and the saga continuing after recovery. A repeated check through the other transport must return the saved decision without increasing the counter. A contract error on a small amount must rule out fail open. On 3 Dec 2026, 21 C# tests, 1 end-to-end test and 55 Python tests passed. For the commands, see the section [all three groups of tests](#compatibility-check).
3. **Done. A direct measurement.** [AntifraudBench](../load/AntifraudBench) now supports both transports and has a k6 scenario for `CheckPayment` modeled on the [HTTP scenario](../load/antifraud.js). Use one set of input data, reuse connections, and count decisions, overload and Redis unavailability separately. Check that the chosen port is ready before the warm-up.
4. **Diagnostics added; they were checked in Docker on 5 Dec** ([result](#result-of-the-diagnostics-5-dec-2026)). Matrix collects a [report by process](../load/Matrix/AntifraudSamples.cs). Compare it with the traces and check the distribution of RPCs.
5. **Three pairs completed, a rerun is needed** by the [method](load-testing.md#http-and-grpc-compared-in-the-antifraud-service). Save the reports of every run, including the failed ones. If CPU is short, repeat on a machine with spare CPU capacity.
6. **Preliminary results published.** Put into the report the date, the SHA of the version checked, the test setup, the commands and an "HTTP / gRPC" table with the spread and the medians. Record the conclusion in the [decision table](decisions.md) and update task 10.

## Matrix diagnostics

Carry out one run on a dedicated Compose environment. `--fresh` clears the test data of PostgreSQL and Kafka. For HTTP, replace `--antifraud-grpc` with `--antifraud`.

```powershell
dotnet run --project load/Matrix -c Release -- --fresh --runs 3 --repeats 1 --duration 60 --antifraud-grpc
```

Matrix sets `MATRIX_AF_DIAGNOSTICS=1` when working with the real antifraud. `load/reports/matrix-*/table.md` and `run-3a-antifraud.md` count the full UTC seconds inside the k6 window. The original `AF_SAMPLE` lines stay in the logs. Check that the seconds are complete for the client and for all four PIDs.

- Request and Recovery show (allow + deny) / (allow + deny + unknown) over the completed checks of the saga. An open breaker counts as unknown. Exceptions without a result are excluded.
- The client's attempts include retries. Calls rejected by the breaker are counted separately. DeadlineExceeded refers to gRPC, and a pipeline timeout is counted on leaving Polly. An HTTP cancellation may have other causes.
- The HTTP/2 peak is the maximum over per-second snapshots of open connections on port 5401. Short connections may not get into a snapshot.
- HTTP and RPC by PID are counted on entry to Python, before the limit check. The duration includes rejections and cancellations and excludes the wait before entry. The event loop delay is measured by the deviation from a 100 ms interval.
- One active PID with one connection shows unevenness. To establish the cause of the timeouts, compare it with the handler delays, the event loop and the traces.

### Result of the diagnostics, 5 Dec 2026

A Matrix 3a run with gRPC finished and wrote the report `load/reports/matrix-20261205-225603/table.md`. The load was 1000 payments/s for 60 s, with four Python processes. The diagnostics cover 61 full seconds of the k6 process window, including its start and finish. The data was obtained from an uncommitted working tree.

All four processes reported for 61 seconds of the window. 830 RPCs reached the handlers: 825 in one process, 5 in another, and none in the other two. The peak number of HTTP/2 connections by per-second snapshots was one. The unevenness is confirmed for this run; the snapshots themselves do not show the history of the connections and do not prove the cause of each timeout.

Out of 17,944 completed saga checks in the original request, 439 got a decision (2.45%). The client made 1753 attempts, including 321 retries, and recorded 1260 `DeadlineExceeded` errors. Separately, the open circuit breaker rejected 17,211 calls before an attempt began. These counters describe different events and do not add up. In the process that received most of the RPCs, the maximum processing time was 68.66 ms and the average 13.01 ms; the time before entering the handler is not included. The client's attempt timeout is 150 ms. The difference has to be investigated through the traces and the waiting time on the client and in the gRPC server.

The journal invariants held. The run did not meet the k6 thresholds, and 166 iterations were dropped. One diagnostic run is not a new paired comparison of the transports. The next experiment is to compare the same load with one and with several connections, keeping the breaker and timeout configuration, and to check the distribution by PID and the share of timely decisions. A sound conclusion then needs paired runs.

## The experiment with the number of gRPC channels

`Antifraud:GrpcChannelCount` sets from 1 to 32 independent clients with separate HTTP handlers. One channel is used by default. Each check picks a channel in turn, and its retries use the same channel. The Polly policy and the breaker are shared. The number of channels created does not guarantee the same number of simultaneously open connections: check the actual peak in the Matrix diagnostics.

In a dedicated environment with Docker Desktop and the Compose infrastructure, run from the project root:

```powershell
.\load\compare-grpc-channels.ps1
```

The script carries out three pairs of separate Matrix 3a runs, alternating the order 1/4, 4/1, 1/4. Each run has 60 seconds of warm-up and 60 seconds of load, one Payments.Api instance and four Python processes. Each run uses `--fresh` and clears the test data of PostgreSQL and Kafka. The runs may take several minutes each because of the recovery queue. The script saves its logs and the hashes of the sources in `load/reports/grpc-channels-*`, and Matrix creates separate report directories `matrix-*`. In a modified working tree the commit SHA does not describe all the sources: the hashes and the patch record the state for checking but do not replace a commit. Until three full pairs are obtained the results remain preliminary.

Compare the share of Request decisions, the distribution of RPCs by PID, the number of open connections, deadlines, calls rejected by the breaker, fail open, the payment p95/p99, 202, dropped iterations, CPU and the invariants. Check that the diagnostic seconds are complete and what the actual load was. Save failed runs separately and explain the outliers. After that, carry out a paired comparison with HTTP and record the decision.

### Results of comparing 1 and 4 channels, 5 Dec 2026

Three Matrix 3a pairs were carried out in the order 1/4, 4/1, 1/4. The base is `698ce50f8dbaeea68a6d8eaf73d1fc78a87f04c9`, and the working tree contained uncommitted changes. The hashes of 413 tracked and non-ignored files and a patch of the tracked changes are saved in `load/reports/grpc-channels-20261205-231450/`. The hashes matched the files right after the run. The patch does not contain the contents of new untracked files.

| Pair | Channels | Matrix report | Request decisions | RPC distribution by PID | Connection peak | p99 other, ms | Fail open | Dropped by k6 | Breaker openings |
|---|---:|---|---:|---|---:|---:|---:|---:|---:|
| 1 | 1 | `matrix-20261205-231459` | 1.57% | 625 / 0 / 0 / 0 | 1 | 442 | 48.14% | 125 | 12 |
| 1 | 4 | `matrix-20261205-231949` | 23.46% | 1879 / 2814 / 0 / 1878 | 4 | 737 | 36.76% | 510 | 8 |
| 2 | 4 | `matrix-20261205-232413` | 6.17% | 1170 / 0 / 0 / 572 | 4 | 470 | 44.92% | 0 | 11 |
| 2 | 1 | `matrix-20261205-232849` | 1.72% | 0 / 0 / 605 / 0 | 1 | 472 | 47.51% | 210 | 12 |
| 3 | 1 | `matrix-20261205-233333` | 1.76% | 0 / 0 / 650 / 0 | 1 | 490 | 47.56% | 713 | 12 |
| 3 | 4 | `matrix-20261205-233821` | 15.08% | 1330 / 1306 / 1328 / 1330 | 4 | 1132 | 41.62% | 1251 | 9 |

Request decisions are the share of completed saga checks that got allow or deny in the original request; exceptions without a result are not in the denominator. The RPCs are listed in the order of the rows of each separate report; PIDs are not matched between runs. The connection peak is the maximum over per-second snapshots. The diagnostic window includes 59 or 60 full seconds of the k6 process window.

Descriptive medians for 1 and 4 channels respectively: decisions 1.72% / 15.08%, fail open 47.56% / 41.62%, p99 other 472 / 737 ms. Four channels spread the RPCs over two to four processes and raised the share of timely decisions in all three pairs. The distribution does not guarantee that the four processes are used evenly.

None of the six runs met the k6 thresholds. In the third pair more than 1% of the planned 60,000 iterations were dropped in both modes, so by the method the pair does not count. In the first pair the counter of the hot merchant's limit overruns showed 45 and 75 payments. The causes of the deviations have not been established. All checks of the journal invariants passed. These results show a direction for investigation but do not allow four channels to be declared a ready solution or to be compared with HTTP. The next steps are to repeat the runs on a machine with spare CPU capacity, investigate the timeouts and make a paired comparison with HTTP.

## Compatibility check

From the project root in PowerShell with Docker Desktop running. Testcontainers builds the Python image from the sources and starts separate containers for the test.

```powershell
dotnet build tests/Payments.Api.Tests/Payments.Api.Tests.csproj
if ($LASTEXITCODE -ne 0) { throw "Build error" }
$runner = "tests/Payments.Api.Tests/bin/Debug/net10.0/Payments.Api.Tests.exe"
& $runner -namespace Payments.Api.Tests.Antifraud
if ($LASTEXITCODE -ne 0) { throw "Client tests failed" }
& $runner -class Payments.Api.Tests.Payments.AntifraudTransportTests
if ($LASTEXITCODE -ne 0) { throw "End-to-end test failed" }
uv run --directory src/antifraud-service --locked pytest -q
if ($LASTEXITCODE -ne 0) { throw "Python tests failed" }
```

## Completion criterion

Both transports have passed the compatibility check. The direct and end-to-end measurements can be reproduced with the published commands. Every step that counts has at least three pairs of runs, the results of the correctness checks and an explanation of the outliers.

The grounds for proposing gRPC as the default are steadily more timely decisions at the same payment flow, without a worse payment p99 or a larger share of fail open. If the differences fit within the spread between runs, we keep HTTP and record this in the conclusion. If comparable series could not be collected, the task stays open.

## A check on one laptop

The stepped experiment was carried out on 6 Dec 2026 on a laptop, with the base `37b5999acf531423c39b17ae391ccdafe23772fd` and uncommitted changes. The results are saved in `load/reports/antifraud-ladder-20261206-132546/`, including the initial information about the state of the sources and the changes made on resuming. The series was interrupted by an error in passing an HTTP argument and was continued after the script and the CPU collection were fixed.

At 150 payments/s one gRPC channel met the thresholds in all three runs of the channel comparison, but in the following three paired runs against HTTP it passed none. HTTP passed one of three. At 300 and 600 payments/s, neither HTTP nor single-channel gRPC met all the criteria. The spread and the dropped iterations limit the conclusions. The antifraud service's CPU was not collected in the first part of the series because of an error in processing the Docker output. The causes of the timeouts and the discrepancies have not been established.

**The decision of 6 Dec 2026.** We keep HTTP/JSON as the default transport and gRPC as an experimental mode chosen with the setting `Antifraud:Mode`. There are no reliable grounds for switching the default yet. If the investigation continues, find out the causes of the instability and measure the delay before entry to Python, and then repeat the comparison under comparable conditions.

### Test environment readiness check, 10 December 2026

Two short diagnostic Matrix 3a runs were carried out on the laptop with commit `cdced2b82fb8`: first gRPC with one channel, then HTTP. Each run cleared the local test databases of PostgreSQL and the Kafka topics (`--fresh`); separate Compose Kafka and Redis were used, a local PostgreSQL on port 5433, four antifraud processes, 150 payments/s, 90% to the hot merchant, 30 seconds each of warm-up and measurement. This is not the series the method requires: there was one run each, the order was not alternated, the dashboard was not running and some of the Ledger metrics are missing. The k3d containers stayed running, and the Kubernetes API was unavailable. Drive C had about 6.2 GiB free before the run.

| Transport | Decisions in the original request | Fail open | p99 of the other merchants | Dropped iterations | Invariants |
|---|---:|---:|---:|---:|---|
| gRPC, 1 channel | 68 of 4363 (1.56%) | 48.35% | 496 ms | 47 | OK |
| HTTP | 839 of 4199 (19.98%) | 38.9% | 1294 ms | 132 | OK |

In both runs the k6 thresholds were broken, and the recovery queue emptied about a minute after the load. The numbers do not establish the cause of the timeouts and do not allow a faster or more reliable transport to be chosen. The reports remain locally in `load/reports/matrix-20261210-221954/` and `load/reports/matrix-20261210-222527/`; the report directory is not in Git. After the check the test data of the last run remained in the local databases.

The full matrix with three pairs and an alternating order was not carried out: already at the preliminary rate neither mode met the criteria, the dashboard was unavailable and disk space was limited. The decision to keep HTTP as the default stands; the task of a conclusive comparison stays open. Before continuing, restore the collection of metrics, free up disk space and find out the cause of the timeouts; repeat the series only in a stable environment.

### Timeout diagnostics and control runs, 10 December 2026

On commit `80cd36f0a9e4` the Compose dashboard was started, and its OTLP port 4317 became available; Matrix no longer warned that there was no dashboard. The presence of the port alone does not confirm that the collected metrics are complete. Free space on C before and after the series was about 10.2 GiB. The Kubernetes containers stayed running; the cluster API had not been responding earlier. The local test databases of PostgreSQL and the Kafka topics were cleared before every run.

All three Matrix 3a runs used 150 payments/s, 90% to the hot merchant, four antifraud processes, 60 seconds of warm-up and 30 seconds of load. Recovery processed the queue and the Ledger invariants held, but none of the runs met the k6 thresholds. The detailed reports are kept locally in the directory `load/reports/`, which is excluded from Git.

| Run | Decisions in the original request | Fail open | p99 of the other merchants | Iterations not sent | Recovery queue empty |
|---|---:|---:|---:|---:|---:|
| gRPC, 1 channel, with tracing (`matrix-20261210-231238`) | 298 / 4376 (6.81%) | 46.56% | 468 ms | 35 | after 79 s |
| gRPC, 1 channel, without tracing (`matrix-20261210-231910`) | 375 / 4386 (8.55%) | 44.14% | 450 ms | 22 | after 77 s |
| HTTP, without tracing (`matrix-20261210-232313`) | 517 / 4298 (12.03%) | 42.84% | 715 ms | 80 | after 80 s |

Tracing collected 7712 attempts over the warm-up, the measurement and recovery. In the k6 window 23:16:09–23:16:43 Moscow time, 825 attempts were found, of which 513 ended in `DeadlineExceeded`; 370 attempts have no matching record of entry to Python. All 455 entries found belong to one process out of four; the per-second snapshots showed at most one HTTP/2 connection. The average server time of these entries is 16.83 ms and the maximum 91.41 ms; it does not include the wait before entering the handler. A missing record does not prove that the request did not arrive: a cancellation and lost logging are possible. The k6 window includes the start and finish of the process and does not exactly match the 30 seconds of planned load.

The control without tracing also showed a large share of fail open and timeouts, so the problem does not disappear when detailed logging is turned off. The uneven distribution and the missing server events point to the need to investigate the wait before entering the handler and the behavior of the connection but do not establish a single cause. One pair does not allow a transport to be chosen; HTTP remains the default mode. The full series with alternation and three runs each was not carried out, because the preliminary runs did not meet the criteria. It is necessary to confirm that the dashboard metrics arrive, to investigate the delay on the client and the server and to repeat the experiment under a stable load.

### Diagnostics of the distribution and telemetry, 12 December 2026

On commit `515fb78d73eb` the local Compose Kafka, Redis and Aspire Dashboard were started. During Matrix, the sources `payments-api` and `ledger-service` appeared in the dashboard UI, including the instruments `payments.antifraud.decisions`, `payments.antifraud.fail_open`, `http.client.request.time_in_queue` and `ledger.payments.applied`; the traces section had records of the Payments API and the Ledger. This confirms that the instruments are registered and the traces arrive but not that the metrics are complete: on opening the chart of `payments.antifraud.decisions` the built-in browser showed `Unable to display chart`, and the values of the chart are not confirmed. The Python antifraud does not export its own OpenTelemetry telemetry at the moment: the Python diagnostics in Matrix come from the `AF_SAMPLE` and `AF_TRACE` logs, not from a dashboard chart. The Matrix trace sampling is 1%, so not all requests are represented there.

Two diagnostic Matrix 3a runs were carried out locally: first one gRPC channel (`matrix-20261212-192801`), then four (`matrix-20261212-193310`); four antifraud processes, 150 payments/s, 90% to the hot merchant, 30 seconds of warm-up and 20 seconds of load, with detailed tracing on. `--fresh` cleared the local databases payments and ledger and the Kafka topics before every run. The Kubernetes containers were running. Drive C had about 12.9 GiB before and 10.9 GiB after the series. The reports and traces are in `load/reports/`, which is excluded from Git.

| Channels | Request decisions | Calls rejected by the open breaker | DeadlineExceeded | Connection peak | RPC by process | Fail open | Invariants |
|---|---:|---:|---:|---:|---|---:|---|
| 1 | 22 / 2918 (0.75%) | 2860 | 173 | 1 | 67 / 0 / 0 / 0 | 48.3% | OK |
| 4 | 6 / 2938 (0.20%) | 2923 | 32 | 4 | 8 / 0 / 12 / 16 | 47.72% | OK |

The diagnostic windows contain 20 and 21 full seconds respectively; breaker events, attempts and final decisions are different counters. With four channels three processes are used, but the share of timely decisions did not grow in this pair. In the run with four channels the k6 threshold was met, but fail open remains high; the first run did not meet the thresholds. One short run with tracing does not show cause and effect and does not allow the number of channels or the transport to be chosen. Access to the handler is limited by the open breaker, while the `DeadlineExceeded` events and the delay before Python have to be localized separately, without the influence of the whole payment pipeline; a missing server log does not by itself prove that a request was lost. Further diagnostics need a controlled direct run with the same budgets and separate accounting of the client queue and the Redis time, a confirmation of the chart values, and then runs without detailed tracing.

### Repeated load checks, 12 December 2026

Commit `70e294c`. On the local laptop, with Kubernetes containers and Compose running, a direct HTTP measurement of the antifraud service was carried out, then one Matrix 3a run without the real antifraud and one with it. This is a preliminary series: the load and all the services share the resources of one machine, and the matrix was not repeated and its order was not alternated. The reports `load/reports/antifraud-bench-20261212-195042/`, `load/reports/matrix-20261212-195409/` and `load/reports/matrix-20261212-195647/` are local and excluded from Git. The test databases payments and ledger and the Kafka topics were cleared before every Matrix run; AntifraudBench cleared Redis test database no. 2.

The direct measurement: four processes, 10,000 merchants, a warm-up of 15 seconds, two runs of 30 seconds each. At 600 checks/s the p99 of successful decisions was 238.9 and 602.2 ms, errors were 50.4% and 92.8%, and 24.7 and 121.7 iterations/s were dropped. At 1000/s the p99 was 187 and 198 ms, errors 54.8% and 57.9%, and 39.3 and 32.3 iterations/s were dropped; the median load of the antifraud service was 283% and 274% of a core, of Redis 23% and 22%, of k6 154% and 153%. The failures included 503 from the limit on concurrent checks and from Redis being unavailable. Because of the errors and drops this is not a reliable measurement of the service's limit; the criterion p99 ≤ 20 ms at 1000 checks/s is not confirmed.

The matrix: 1000 payments/s, 90% to the hot merchant, a warm-up of 30 seconds, a measurement of 60 seconds. Without the real antifraud the p99 of the other merchants was 2429 ms, 15,430 iterations were dropped, and HOT updates were 94.4%. With the antifraud service the p99 was 1037 ms, 2997 iterations were dropped, HOT updates were 99.9%, fail open was 48.66%, and there were 27 timely Request decisions out of 17,692 (0.15%). In both runs there were no cancellations for the other merchants and `/invariants` returned OK, but the k6 thresholds were broken; the different actual flows and the open breaker do not allow the performance to be compared. The matrix criterion was not met.

The dashboard check above confirmed the sources of the instruments and the arrival of individual traces of the Payments API and the Ledger; the chart was not displayed in the built-in browser, and the values and completeness of the metrics are not confirmed. At the time of these runs the Python antifraud service did not emit OpenTelemetry data; Matrix writes the diagnostic events to logs. Following a specific request through both services with OpenTelemetry is not confirmed yet. Still to do: check the charts in a supported browser, add telemetry to the antifraud service and correlate the requests. A usable load comparison also requires eliminating the timeouts and confirming that the generator and the services have enough resources.

### Checking the Redis timeout under a small load, 12 December 2026

On commit `f6700b8` the direct HTTP measurement of AntifraudBench was repeated with four processes: 100 and 300 checks/s, two runs of 20 seconds each, a warm-up of 15 seconds, 10,000 merchants. First a series with `ANTIFRAUD_REDIS_TIMEOUT_MS=20`, then one with 40; the order was not alternated. Both series used the local Redis and cleared its test database no. 2. Kubernetes and other applications stayed on; the free space on C before and after was about 10.7 GiB. The reports are in the directories `load/reports/antifraud-bench-20261212-200412/` and `load/reports/antifraud-bench-20261212-200645/`, excluded from Git.

| Checks/s | Redis timeout | p99 of successful decisions, ms | Errors by run | 503 responses, redis unavailable | Drops, iterations/s |
|---|---:|---|---|---|---|
| 100 | 20 ms | 20.2 / 21 | 0.8% / 0% | 11 / 0 | 0 / 0 |
| 100 | 40 ms | 26 / 17 | 0% / 0% | 0 / 0 | 0 / 0 |
| 300 | 20 ms | 88.9 / 129 | 1.4% / 2.6% | 58 / 62 | 0 / 0.2 |
| 300 | 40 ms | 52 / 56 | 0.1% / 0.2% | 0 / 2 | 0 / 0 |

At 300/s in this sequence, increasing the timeout coincided with fewer `redis unavailable` responses and overloads; the p99 of successful decisions still exceeded 20 ms. This is a direct test without the Payments API: it does not prove that changing the timeout will eliminate the saga's timeouts, and it does not measure decisions missing because of errors. It would be unwise to change the working timeouts on the basis of two non-alternated runs: the load on the laptop varies, and a longer Redis wait takes up a check slot and the client's budget. A series is needed that alternates 20/40, measures the Redis time, the share of overloads and the drops, and checks the full payment path with the same settings. The production config was not changed.

The check of the charts and of Python's own telemetry stays open: earlier the dashboard registered the .NET sources and traces, but the chart did not open in the built-in browser, and the Python service did not export its own OpenTelemetry metrics. We still need a full test series in a stable environment, and the cause of the timeouts still has to be eliminated.

## Diagnostics of gRPC delays

For a short investigation, turn on detailed events with the parameter `--grpc-trace` together with `--antifraud-grpc`. The example below runs three measurements on one machine, 150 payments/s, 30 seconds of measurement and 60 seconds of warm-up. `--fresh` clears PostgreSQL and Kafka before the run.

```powershell
dotnet run --project load/Matrix -c Release -- --fresh --runs 3 --rate 150 --repeats 3 --duration 30 --warmup 60 --antifraud-grpc --grpc-channels 1 --grpc-trace
```

Matrix writes the report directory to the console. Run `./load/read-grpc-trace.ps1 -Folder <directory>` to merge the logs into `grpc-attempts.csv`. The identifier of each attempt is passed in a header only when the diagnostics are on. The events contain the start and end time of the client and of the handler, durations by a monotonic clock, the client's status and the Python PID. Retries have different identifiers. The data covers the warm-up, the measurement and recovery. To analyze a specific window, select attempts by their start time in the original k6 logs and take the events at the borders into account.

The clock difference between Windows and the container has not been checked, so `ApparentBeforeServerMs` includes a possible clock offset and the delay of writing the log. A missing Python record may mean a cancellation before entering the handler or a lost log. Compare with the per-second diagnostics, the timeouts and the CPU, and do not draw a conclusion about the cause from one field. Detailed logging of every RPC affects the results. Compare with a control run without `--grpc-trace` before drawing conclusions about performance.
