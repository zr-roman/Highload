# Load test results

**English** | [Русский](load-testing.ru.md)

How many payments per second stage 1 sustains on a laptop, where its knee is, what limits it, and whether the money adds up under overload. The path of a payment: k6 → Payments.Api → the payments database (the payment and an outbox row) → OutboxRelay → Kafka → Ledger.Service → the ledger database.

The reports of the later stages follow in order. The current result is 2000 payments per second: [the final series of stage 7](#stage-7-the-final-series).

## In short

- **Payment intake sustains 1500 per second with p99 = 48 ms.** The knee is between 1500 and 2000: at 2000 p99 grows sixfold, to 290 ms, and k6 can no longer send 2.3% of the payments in time. The ceiling is about 1850–2100 payments per second, when the laptop's processor is 94% busy.
- **The whole system without a journal lag sustains about 1500 per second.** Above that payments are still accepted, while events build up in the outbox and are worked through after the peak: the outbox acts as a buffer.
- **The payment and ledger records match under overload too.** After steps of up to 3000 per second, when up to 116,000 events had built up in the outbox, the reconciliation showed 1,553,112 captured payments in the payments database and exactly the same number in the journal. There are no stuck payments.
- **On this laptop the asynchronous part is limited by the Docker Desktop port forwarding.** All Kafka traffic goes through the process `com.docker.backend`, and Windows kept it in efficiency mode with the priority `Idle`. With the processor 94% busy it got almost no time, and the relay moved about 100 events per second instead of 1900.
- **The method matters no less than the hardware.** The same load of 1500 per second in Debug with a trace of every request and in Release with 1% trace sampling differs in response time by a factor of 14–26.

## Test setup

| | |
|---|---|
| Laptop | the same as in the [PostgreSQL study](postgres-experiments.md): Intel Core i5-8250U (4 cores / 8 threads, ~2.27 GHz under load), 24 GB, SSD, Windows 11 |
| PostgreSQL | 15.12, native, port 5433, `shared_buffers` = 1 GB |
| Kafka | apache/kafka 4.0.0, one node in KRaft mode, in Docker Desktop (WSL2); topic `payments.captured`, 8 partitions |
| Telemetry | Aspire Dashboard in Docker, OTLP |
| Payments.Api | .NET 10, Release; a pool of 16 connections, `statement_timeout` = 5 s; the relay reads the outbox in batches of 500 |
| Ledger.Service | .NET 10, Release; a pool of 8 connections; a batch per partition of up to 500 payments or 20 ms |
| Bank | a stub inside Payments.Api: answers without a delay, declines 2% of payments |
| Load generator | k6 on the same machine |

Everything runs on one laptop and shares one processor. This is the main limitation of the test setup, and below it shows in all the conclusions.

## Method

- **An open load model.** The `constant-arrival-rate` scenario in [load/payments.js](../load/payments.js): payments arrive at a given rate, however slowly the service responds. In a closed model, where N users send requests in a loop, a slow service quietly reduces its own load.
- **Virtual users (VUs).** At the time of this report (commit `032dfbe`), 10% of the given rate were created in advance (at least 50), 500 in total at most. If there is no free VU at the moment of sending, k6 does not send the payment and counts it in `dropped_iterations`. Such payments are neither in the load nor in the percentiles, so their share is a separate threshold.
- **The thresholds at which a step counts:** fewer than 1% errors, p95 < 200 ms, p99 < 500 ms, less than 1% of the planned payments not sent.
- **Build and telemetry.** The services are in Release. Traces are sampled at 1% (`OTEL_TRACES_SAMPLER=parentbased_traceidratio`, `OTEL_TRACES_SAMPLER_ARG=0.01`); metrics are counted for all requests.
- **Warm-up.** Before the first step, 20 seconds of load of no more than 1000 per second without a measurement. The steps are run by [load/ladder.ps1](../load/ladder.ps1); it saves the charts of each step to a k6 HTML report.
- **A clean state.** A step starts with an empty outbox.
- **Correctness.** After every step `/invariants` (double entry, balances matching the postings, a zero sum of balances), and after the series a reconciliation of the payments database with the journal.
- **Journal lag.** I compare the growth of `payments` in `/invariants` with the number of captured payments. Captured payments are 98% of the successful requests: the other 2% are declined by the bank (31,492 of 1,584,604 by the reconciliation).

I did not arrive at this method right away. The first series ran in Debug, without a warm-up and with a trace of every request. What this changes is in the section ["What distorted the first series"](#what-distorted-the-first-series).

## Stepped load

The series of 21 Oct, 19:47–19:53: Release, 1% trace sampling, a warm-up, one minute per step.

| Target, /s | Actual, /s | p50, ms | p95, ms | p99, ms | Maximum, ms | Not sent | Errors |
|---|---|---|---|---|---|---|---|
| 1500 | 1499 | 3.3 | 16 | 48 | 189 | 0.07% | 0 |
| 2000 | 1949 | 6.1 | 161 | 290 | 1,300 | 2.3% | 0 |
| 2500 | 1844 | 195 | 481 | 686 | 1,880 | 26% | 0 |
| 3000 | 2085 | 202 | 383 | 523 | 979 | 30% | 147 |

![Stepped load](img/load-ladder.png)

- **1500: all thresholds met.** A separate two-minute run at 1500 gave p50 = 3.6 ms, p99 = 76 ms, 0.3% not sent, and by the end of the run the journal had fully caught up with the payments.
- **2000 is the knee.** p99 grew sixfold, and k6 did not send 2.3% of the payments.
- **2500 and 3000 are saturation.** The actual rate stops growing and stays at about 1850–2100 per second. k6 hit the limit of 500 VUs (`Insufficient VUs` in the log), so the latency does not grow any further: with 500 requests in progress and ~1850 responses per second it is about 500 / 1850 ≈ 0.27 s (Little's law). Everything above that goes into "not sent".
- **The 147 errors at 3000 are refused TCP connections in the first second** (`connectex: ... actively refused it`). k6 opens 300 connections at once, the queue of incoming connections overflows, and Windows refuses them. The service itself did not return a single error at any step.

## Correctness under overload

The reconciliation after the steps, once the queue had been worked through:

| | |
|---|---|
| Captured in the payments database (`status = 'captured'`) | 1,553,112 |
| Recorded in the journal (`processed_payments`) | 1,553,112 |
| Declined by the bank | 31,492 (2.0%) |
| Stuck in `created` | 0 |
| Rows in the outbox | 0 |
| `/invariants` | ok: 0 unbalanced payments, 0 mismatches between balances and postings, the sum of all balances is 0 |

This is the total for all runs since the start of the tests, including the steps of up to 3000 per second. Not a single payment was lost or recorded twice. Three mechanisms do this: an outbox row is written with the same SQL command as the status change; Kafka delivers an event at least once; the journal filters out repeats by `processed_payments`. After runs A–C (below), where the lag reached about 220,000 events, `/invariants` also returned ok every time.

## What limits payment intake

![The processor during the 2500/s step](img/load-cpu.png)

- **The laptop's processor is 94% busy:** PostgreSQL 47.5%, Payments.Api 19.9%, k6 16.3%.
- **The database does not keep anyone waiting.** In `pg_stat_activity`, 11–18 of the Payments.Api connections are idle (`idle`, `ClientRead`) and 1–5 are active. Requests wait for the processor in the application itself, not for a response from the database.
- **The forecast from the PostgreSQL study was confirmed.** There, without hot rows, the database gave ~4600 transactions per second, "that is roughly ~2,300 payments at two transactions per payment". The result was 1850–2100, and now k6, the services and Kafka share the processor too.
- **k6 itself takes a sixth of the processor.** With a separate machine for the load generator the ceiling would be higher.

## The asynchronous part: why the journal lags

### Observation

At steps from 2000 the outbox grew almost at the rate at which payments were captured. The estimate is from `count(*)` snapshots every few seconds:

| Step | Outbox growth | Payments captured |
|---|---|---|
| 2000 | ~1870 per second | ~1910 per second |
| 2500 | ~2000 per second | ~1810 per second |
| 3000 | ~2160 per second | ~2040 per second |

So under load the relay moved almost nothing. The Ledger was idle at that time: no events were arriving. As soon as a step ended, the outbox was worked through quickly. There are no relay errors in the Payments.Api logs: it was not failing, it was starving.

### Where the relay loses time

The metric `payments.outbox.stage.duration` divides the relay loop into stages. P50 at a load of 2000 per second:

| Stage | Batch of 500 (run A) | Batch of 5000 (run B) |
|---|---|---|
| Reading a batch from the outbox (`read`) | 5–25 ms | 25–75 ms |
| Sending to Kafka and waiting for confirmations (`produce`) | from 2.5 to 10 s and more | 10 s and more |
| Deleting the sent rows (`delete`) | 5–50 ms | up to 50 ms, a one-off spike of 500 ms |

10 s is the upper bound of the default histogram buckets; in reality it could have been longer. When the outbox is small (the run at 1500 per second), the same read takes less than a millisecond: `EXPLAIN ANALYZE` showed 0.9 ms. Postgres is not the relay's bottleneck; the bottleneck is sending to Kafka.

### Experiments A, B, C

A load of 2000 per second, 2 minutes, a warm-up, an empty outbox at the start.

| | A | B | C |
|---|---|---|---|
| Relay batch | 500 | 5000 | 5000 |
| Priority of `com.docker.backend` | `Idle` (efficiency mode) | `Idle` | `Normal` |
| Captured during the run, with the warm-up | 246,000 | 251,000 | 243,000 |
| Reached the journal during the run | 32,000 (13%) | 29,000 (12%) | 71,000 (29%) |
| Intake: p50 / p95 / p99, ms | 13 / 260 / 425 | 9 / 126 / 266 | 36 / 290 / 412 |
| Not sent | 3.5% | 1.4% | 4.8% |

![The relay under load](img/load-relay.png)

- **B: large batches did not help.** If the relay were limited by the time of one exchange with Kafka, a batch 10 times larger would give 10 times more events. Instead the sending time grew together with the batch: the path to Kafka is limited by the volume of data, not by the number of exchanges.
- **Why the path to Kafka is so narrow.** Kafka runs in the Docker Desktop virtual machine, and on Windows port 9092 is listened to by the process `com.docker.backend`, which copies the bytes into it. Windows kept this process in efficiency mode, that is, with the priority `Idle` and the right to run it on slow cores. With the processor 94% busy, it got time only in the pauses. The virtual machine with Kafka took 0.6% of the processor at that time: almost nothing reached the broker.
- **C: the normal priority helped more than twofold.** 71,000 events reached the journal against 29,000–32,000, but that is still less than a third of the captured payments. By an estimate from `pg_stat_user_tables` the relay moved about 1000 events per second under load, and fewer had reached the journal by the end of the run: the Ledger reads Kafka through the same Docker process.
- **The processor has to be shared.** The time the asynchronous part got was taken from payment intake: the response time in C is worse than in B. The spread between runs is large (A and B differ twofold with one parameter changed), but the direction is logical.

**Result.** At 2000 per second this laptop does not have enough processor for both halves of the system: intake holds only as long as the asynchronous part starves. Without a journal lag the platform sustains about 1500 per second. Above that the outbox works as a buffer and is worked through after the peak, without losses.

## What distorted the first series

| | Series 1, 20 Oct | Series 2, 21 Oct, night | Series 3, 21 Oct, evening |
|---|---|---|---|
| Build and traces | Debug, a trace of every request | Debug, a trace of every request | Release, 1% sampling |
| Warm-up | no | no | 20 s |
| VUs created in advance | 50 | 10% of the rate | 10% of the rate |

Series 1:

| Target, /s | Actual, /s | p50, ms | p95, ms | p99, ms | Not sent |
|---|---|---|---|---|---|
| 200 | 200 | 3.4 | 7.7 | 18 | 0 |
| 500 | 491 | 4.4 | 37 | 125 | 1.8% |
| 1000 | 997 | 6.5 | 26 | 51 | 0.3% |

Series 2 (step 1000 ran right after a restart of the services, with the live k6 page open):

| Target, /s | Actual, /s | p50, ms | p95, ms | p99, ms | Not sent |
|---|---|---|---|---|---|
| 1000 | 990 | 7.8 | 56 | 144 | 1.0% |
| 1500 | 1362 | 86 | 348 | 658 | 9.1% |
| 2000 | 1675 | 183 | 423 | 670 | 16% |
| 2500 | 1894 | 213 | 383 | 639 | 24% |
| 3000 | 1815 | 241 | 433 | 637 | 39% |

![Release against Debug](img/load-release-vs-debug.png)

1. **Release and trace sampling.** By default `dotnet run` builds Debug. A trace for every request means thousands of spans per second, which the dashboard receives on the same laptop. The median at 1500 per second fell from 86 to 3.3 ms.
2. **Warm-up.** The first run in Release (1500 per second, 2 minutes) went without a warm-up: the median is already 4.2 ms, but p99 = 656 ms and 3.7% were not sent. The same run with a warm-up and an empty outbox: p99 = 76 ms, 0.3% not sent.
3. **The VU pool.** In series 1 k6 created 50 VUs in advance. Any hitch longer than 50 / RATE seconds turned into unsent payments, which are not in the percentiles, and the tail latencies looked better than it was. After that the pool was 10% of the rate; the current `load/payments.js` creates a quarter of the rate (`RATE / 4`).
4. **One run is not a measurement.** In series 1 step 500 came out worse than 1000 (p99 125 ms against 51) because of a hitch in the middle of the run, and runs A and B differ twofold. Only runs from the same state can be compared, and an unexpected result has to be checked with a repeat.
5. **The live k6 page keeps the process running.** While the web dashboard tab is open, k6 does not finish: this is by design, to leave time to download the report. In `ladder.ps1` the live page is off, and the charts are saved to HTML.

## Peculiarities of the test setup

- **The load generator on the same machine** takes 16% of the processor.
- **Docker Desktop port forwarding and the Windows efficiency mode.** Before a run, check the priority of the process that listens on the Kafka port: it must be `Normal`. After a restart of Docker Desktop, efficiency mode may come back.
- **The limit of 500 VUs** caps the latency measured at saturation.
- **Refused TCP connections in the first second** when 250–300 VUs or more are created in advance.
- **`/invariants` reads all postings.** With 3.5–4.5 million postings the check under load did not fit into `statement_timeout` = 10 s and returned 500. Now it has its own limit of 2 minutes (`SET LOCAL statement_timeout`), and the consumer keeps its 10 seconds.
- **Kafka retention in this setup is 1 hour and 64 MB per partition.** If the Ledger lags further than that, events are deleted unread. In production the retention must exceed the worst lag with a margin.
- **Estimating the outbox size.** `n_live_tup` from the statistics is approximate. `count(*)` is more precise, but under load on a bloated table it took seconds itself.

## What follows from this for production

- **Kafka on its own machines**, without a middleman between the service and the broker. The relay and the consumers scale separately from payment intake.
- **Lag metrics for the asynchronous part and an alert on them:** the age of the oldest outbox row and the lag of the Ledger consumer. In these runs they would have shown the problem at once, without waiting for the reconciliation.
- **The working load should be well below the point where the system holds as a whole.** For this laptop that is about 1100–1200 payments per second.
- **The outbox as a buffer is a virtue of the architecture:** payment intake does not depend on Kafka. But the buffer has to be monitored, and the broker's retention calculated from the worst lag.
- **Measure in Release and with trace sampling, with the load generator on a separate machine.**

## Next steps

- Lag metrics: the age of the oldest outbox row (a gauge in Payments.Api) and the lag of the Ledger consumer.
- The exact knee: steps from 1500 to 2000 in increments of 100.
- A long run: 10–15 minutes at ~1200 per second, for checkpoints, autovacuum and stability.
- Reduce the processor load from Postgres: automatic statement preparation in Npgsql (`Max Auto Prepare`), micro-batches in Payments.Api.
- Kafka client statistics (librdkafka: `rtt`, `int_latency`): separate the latency inside the client from that on the path to the broker.
- A chaos test (stage 3): stop the Ledger and Payments.Api in the middle of the load and check the reconciliation.

## How to reproduce

The services, each in its own window:

```powershell
docker compose up -d

# Ledger window
$env:OTEL_TRACES_SAMPLER = "parentbased_traceidratio"
$env:OTEL_TRACES_SAMPLER_ARG = "0.01"
dotnet run -c Release --project src\Ledger.Service

# Payments.Api window: the same two variables and metrics every 5 seconds
$env:OTEL_TRACES_SAMPLER = "parentbased_traceidratio"
$env:OTEL_TRACES_SAMPLER_ARG = "0.01"
$env:OTEL_METRIC_EXPORT_INTERVAL = "5000"
dotnet run -c Release --project src\Payments.Api
```

The priority of the process that forwards the Kafka port must be `Normal`:

```powershell
Get-Process -Id (Get-NetTCPConnection -LocalPort 9092 -State Listen).OwningProcess | Select-Object Id, ProcessName, PriorityClass
```

During the run: what the Postgres connections are doing and how many rows are in the outbox (`psql -p 5433 -U postgres -d payments`):

```sql
SELECT datname, state, wait_event_type, wait_event, count(*),
       (SELECT n_live_tup FROM pg_stat_user_tables WHERE relname = 'outbox') AS outbox
FROM pg_stat_activity
WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()
GROUP BY 1, 2, 3, 4
ORDER BY 5 DESC \watch 2
```

The steps and the experiment with the relay batch:

```powershell
powershell -ExecutionPolicy Bypass -File load\ladder.ps1 -Rates "1500,2000,2500,3000"
powershell -ExecutionPolicy Bypass -File load\ladder.ps1 -Rates "2000" -Duration 120s

# relay batch of 5000: in the Payments.Api window before dotnet run
$env:Outbox__BatchSize = "5000"
```

The stages of the relay loop are in the dashboard: Metrics → `payments-api` → `payments.outbox.stage.duration`, filter `stage`.

The reconciliation once the outbox is empty: `captured` must match `payments` from `/invariants`, and `stuck` and `outbox` must be zeros.

```powershell
psql -p 5433 -U postgres -d payments -c "SELECT count(*) FILTER (WHERE status = 'captured') AS captured, count(*) FILTER (WHERE status = 'declined') AS declined, count(*) FILTER (WHERE status = 'created') AS stuck, (SELECT count(*) FROM outbox) AS outbox FROM payments"
Invoke-RestMethod http://localhost:5200/invariants
```

Cleanup before a new series, after the reconciliation and with the services stopped. **It deletes all payments and the whole journal**, so save the results you need first:

```powershell
psql -p 5433 -U postgres -d payments -c "TRUNCATE payments, outbox"
psql -p 5433 -U postgres -d ledger -c "TRUNCATE postings, processed_payments, accounts"
```

# Stage 3: the hot merchant

One merchant gets half or 90% of all payments. The question: does it get in the way of the other 49, in payment intake and in the asynchronous part, where all of its events go to one Kafka partition. Below is a measurement **before** the changes to the limiter and one **after** step 4a, where the limiter stopped turning off when Redis fails.

## In short

- **The limiter protects the other merchants as long as Redis responds.** At 1500 payments per second with a hot merchant at 90%, the others have p99 = 126 ms and the thresholds are met. Without the limiter it is 758 ms, and k6 did not send 15% of the payments.
- **When Redis does not respond, the limiter turns off, and the hot merchant overloads the platform.** The limiter waits for Redis for 100 ms and after a timeout lets everyone through without a limit for 5 seconds. In repeat 5c there were 211 such timeouts: the hot merchant got 512 payments per second with a limit of 200, the p99 of the others grew to 1053 ms, and 18% were not sent. In run 2 (hot at 50%) the median is 2962 payments above the limit in 2 minutes.
- **Kafka isolates the hot merchant in the asynchronous part.** Without the limiter its partition gets 1000–1200 events per second and its lag reaches 9,500 (the median of the maximums; 18,000 in 6a), while the other partitions have about 170. The journal catches up in 1–5 seconds after the end of the load.
- **The knee of the test setup without skew is between 1000 and 1500 per second.** At stage 1 it was between 1500 and 2000, but then the bank was a stub inside Payments.Api. Now it is an emulator over HTTP with a delay of 50 ms plus up to 20 ms of jitter, and there is a request to Redis for every payment.
- **All Ledger invariants hold:** `/invariants` is ok after each of the 18 runs.
- **After step 4a a Redis failure no longer lifts the limit.** During a failure each Payments.Api instance limits merchants itself. The rest of the time a payment passes only if both Redis and the local bucket agree. Above the limit: 0 in all 15 repeats with the limiter. Before step 4a the worst repeat gave 37,036.
- **The Redis timeouts at 1500 per second come from the load on the laptop, not from Redis.** Redis always responds, only sometimes later than 100 ms: the median of such responses is 121 ms. The response waits for the processor together with everything else.
- **Once every 5 minutes the platform slowed down because of the Npgsql connection pool.** The pool was closing idle connections, and the load opened them again at once. With `Minimum Pool Size` equal to the maximum this went away.
- **With two Payments.Api instances a Redis failure of 10 seconds costs about 3,000 payments above the limit**, with one, from 0 to 83. The local bucket of each instance sees only half of the merchant's payments and is full by the start of the failure.
- **The hot merchant's quota (step 5) works like a term of a contract.** With a quota of 1000 per second it gets 429 only above it, the others get not a single 429, and their p99 is like that under an even load of the same volume: 185 ms against 167.
- **A bank failure for one merchant no longer stops the others (step 6).** While all bank calls went through one circuit breaker, the hot merchant's failures opened it for everyone: the others got 202 for 99.9% of their responses. With a separate pipeline for a merchant with a quota it is 0%.
- **A second Ledger instance does not help the hot merchant (step 7).** Its whole partition is with one instance. With a slow writer (a batch of one payment) it is written at about 330 payments per second with one instance and with two, while an even load is sped up by the second instance 1.76 times. The hot merchant's neighbors in the instance lag together with it: an instance writes all its partitions in one loop. A salted key for a large merchant spreads its flow over all partitions, and both instances write it as fast as an even load; the cost is that all partitions lag, not only the neighboring ones.
- **The result of the stage: with 90% at the hot merchant the others do not notice it.** The p99 of the others is 209 ms against 202 under an even load of the same volume, the lag of the other partitions is 92 against 92, above the limit 0, 202 responses 0. The hot merchant gets 429 only above its quota. The "before" and "after" table is in the section "Stage 3 result".

## Test setup and method

Differences from stage 1:

| | |
|---|---|
| Bank | a Go emulator over HTTP: a delay of 50 ms plus up to 20 ms of jitter, declines 2% |
| Limiter | a token bucket in Redis per merchant: 200 per second, a burst of 400. Before step 4a: if Redis did not respond within 100 ms, the limit was off for 5 seconds (`RedisCircuitBreaker`). What changed is in the section "After" |
| Kafka | apache/kafka 4.3.2: in 4.0.0, after the clock moved back, the group coordinator stopped writing the group's state, and the Ledger lost its partitions ([KAFKA-19888](https://issues.apache.org/jira/browse/KAFKA-19888)) |
| Load | 50 merchants; the hot one is merchant 1, and the other payments are split equally between the other 49. The thresholds are on the `merchant:other` requests: p95 < 200 ms, p99 < 500 ms, errors < 1%, not sent < 1% |

- **The matrix** is [load/Matrix](../load/Matrix): six runs of 120 seconds, three times each; the repeats are interleaved (1a, 2a … 6a, then 1b …), so that a slow minute of the laptop does not fall on one run. Run 6 is without the limiter, after a restart of Payments.Api.
- **One starting point.** The matrix was started with `--fresh`: the payments and ledger databases are empty, and the topic and the Ledger group are created anew. By the end of the matrix the journal has 1.9 million payments. Without the cleanup matrices cannot be compared: the `/invariants` check and the search for stuck payments in `PaymentRecovery` are slower on large tables. With 6 million payments `PaymentRecovery` scanned the whole `payments` table on almost every pass and failed with a timeout, and the platform was noticeably slower. Now recovery looks for stuck payments in the queue `pending_payments` (the section "Index for finding stuck payments"), but `/invariants` still reads the whole journal.
- **The warm-up** is 60 seconds after every start of Payments.Api.
- **The outbox and lag** are measured by the matrix once a second; a sample for which Postgres or Kafka took longer than 2 seconds is dropped, since its lag is inflated.
- The table shows the median of three repeats.

## Before the changes to the limiter

The matrix of 8 Nov, 18:19–18:59.

| Run | Payments/s | Hot | Limiter | p99 of the others, ms | p99 of the hot one (201), ms | Hot merchant admitted, /s | Above the limit | Limiter turned off | Not sent | Lag: hot / other partitions | Thresholds |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | on | 181 | — | — | — | 9 | 0.21% | — / 116 | not met in 1 of 3 |
| 2 | 1000 | 50% | on | 209 | 285 | 228 | 2,962 | 13 | 0.62% | 185 / 52 | not met in 1 of 3 |
| 3 | 1000 | 90% | on | 93 | 101 | 203 | 0 | 0 | 0% | 32 / 6 | ok |
| 4 | 1500 | — | on | 460 | — | — | — | 113 | 2.3% | — / 267 | not met in 3 of 3 |
| 5 | 1500 | 90% | on | 126 | 172 | 204 | 38 | 5 | 0.5% | 101 / 16 | not met in 1 of 3 |
| 6 | 1500 | 90% | off | 758 | 750 | 1,139 | — | — | 15% | 9,516 / 167 | not met in 3 of 3 |

**Above the limit** is how many more of the hot merchant's payments were accepted than its bucket lets through in a run: 400 + 200 × 120 = 24,400. **Limiter turned off** is how many times Redis did not respond within 100 ms.

- **With the limiter, a hot merchant at 90% relieves the platform rather than loading it.** Runs 3 and 5 are faster than runs 1 and 4 without skew: a 429 response is cheap, and only about 200 of the hot merchant's payments per second are accepted. Run 5 at 1500 per second is faster than run 1 at 1000.
- **Without the limiter (run 6) the hot merchant takes the processor from everyone.** Payments.Api accepts 1100–1200 of its payments per second, and the others get p99 = 758 ms, 6 times worse than run 5 with the same load.
- **The limiter's leaks come from Redis timeouts.** In 3b, 3c and 5b there were no timeouts, and above the limit is zero. One timeout in repeat 3a means 4,075 extra payments: 5 seconds without a limit at 900 requests per second from the hot merchant. In repeat 5c the timeouts came in series, the limit was off for most of a minute, and the platform behaved almost as if there were no limiter.
- **The asynchronous part isolates the hot partition.** In run 6 the lag of the hot partition grows throughout the load, to 9,500 messages, while the others stay at about 150: one writer per partition in the Ledger keeps the hot merchant from delaying others' events. The outbox does not build up meanwhile: it is no older than 1.3 seconds.
- **1500 without skew is already past the knee** (run 4): p99 = 460 ms, 2.3% not sent, and the thresholds were not met in any repeat. At 1000 the thresholds were met in two of three repeats.

**Caveats.**
- The first round of repeats is slower than the others even after a 60-second warm-up: 1a is 562 ms against 180 and 181 in 1b and 1c, 4a is 876 against 460 and 365. The median of three repeats smooths this out, but the cause is worth finding: perhaps the freshly cleaned database grows from zero, or it is Kafka after being recreated.
- Repeat 5c is a Redis failure in the middle of the load, not a property of the run: 5a and 5b had 5 and 0 timeouts. But this failure is exactly what shows the main risk of the current limiter.
- The matrix could not check the priority of the Docker process: no process on Windows was listening on port 9092. `com.docker.backend` ran with the priority `Normal`.

## After: a local limit when Redis fails

Step 4a changed two things in `Payments.Api/RateLimiting`:

- **While Redis does not respond, the instance counts the limit itself.** Previously the limit was off for 5 seconds after a timeout. Now `LocalMerchantLimiter` decides during that time: a token bucket per merchant in the process memory (`PartitionedRateLimiter`) with the same limit, 200 per second and a burst of 400.
- **Only a trial request closes the breaker.** Previously any Redis response closed it, including one to a request sent before the failure. Under load the breaker flickered: it opened and closed several times per second, and each time requests waited for the hung Redis again. Now, after a 5-second pause, one trial request goes to Redis, and only its response brings the shared limit back.

The matrix of 9 Nov, 17:00–17:40, with the same settings and also with `--fresh`. Medians of three repeats, "before" → "after":

| Run | Payments/s | Hot | Limiter | p99 of the others, ms | Not sent | Above the limit | Redis failures |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | on | 181 → 157 | 0.21 → 0.05% | — | 9 → 0 |
| 2 | 1000 | 50% | on | 209 → 128 | 0.62 → 0.13% | 2,962 → 774 | 13 → 1 |
| 3 | 1000 | 90% | on | 93 → 93 | 0 → 0% | 0 → 0 | 0 → 0 |
| 4 | 1500 | — | on | 460 → 360 | 2.3 → 1.1% | — | 113 → 16 |
| 5 | 1500 | 90% | on | 126 → 125 | 0.5 → 0.12% | 38 → 754 | 5 → 1 |
| 6 | 1500 | 90% | off | 758 → 383 | 15 → 0.81% | — | — |

**Redis failures** are the lines `Redis did not answer` in the Payments.Api log. Before step 4a the flickering breaker wrote a line on every opening, so the "before" number is larger than the number of failures. After it, there is one line per failure.

- **The worst case is closed.** Of the nine repeats with a hot merchant and the limiter, the most above the limit is 1,858 (2a, three Redis failures). Before step 4a there was repeat 5c: 37,036 above the limit, the hot merchant getting 512 payments per second with a limit of 200, and the others p99 = 1053 ms.
- **The cost of one failure is about two bucket bursts.** One Redis failure is 754–784 payments above the limit (5a, 5c, 2c). The first 400: the local bucket is full at the start of the failure, and it does not know how much the merchant has already spent in Redis. Up to 400 more: the bucket in Redis refills during the failure because it does not see the payments let through locally. Both trade-offs are written down in `LocalMerchantLimiter`.
- **A typical repeat of run 5 got worse: 38 → 754.** Before step 4a most of the times the limiter "turned off" were flickering: the breaker closed within milliseconds, and a short failure let almost nothing through. Now every failure means 5 seconds of the local limit and two bursts. This is the cost for a long failure no longer lifting the limit altogether.
- **There is no more flickering.** The lines in the log come in pairs: "did not answer", then "answers again", when the trial request got a response, usually after 5 seconds and occasionally after 10, if the first trial did not get an answer from Redis either. At 1500 per second without skew (run 4) Redis failed to respond within 100 ms 16 times per repeat. This was no threat to the merchants: each has about 30 payments per second, below the limit.
- **Response times cannot be compared between matrices.** Run 6 goes without the limiter and step 4a does not concern it, yet the p99 of the others fell from 758 to 383 ms and "not sent" from 15% to 0.81%. Runs 1 and 4 differ from day to day in the same way. So it is the columns "Above the limit" and "Redis failures" that speak about step 4a, not p99.
- **The first round of repeats is still slower:** 1a is 456 ms against 157 and 147 in 1b and 1c.

### The local bucket follows Redis

While Redis responds, for every payment let through by Redis the filter also spends a token in the local bucket. A failure starts with what the merchant had left, not with a full bucket. The matrix of 9 Nov, 17:51–18:30, medians; in parentheses, the matrix after the first part of step 4a:

| Run | Payments/s | Hot | Limiter | p99 of the others, ms | Not sent | Above the limit | Redis failures |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | on | 140 (157) | 0% (0.05%) | — | 0 (0) |
| 2 | 1000 | 50% | on | 126 (128) | 0% (0.13%) | 0 (774) | 1 (1) |
| 3 | 1000 | 90% | on | 84 (93) | 0% (0%) | 0 (0) | 0 (0) |
| 4 | 1500 | — | on | 277 (360) | 0.45% (1.1%) | — | 12 (16) |
| 5 | 1500 | 90% | on | 112 (125) | 0.04% (0.12%) | 465 (754) | 1 (1) |
| 6 | 1500 | 90% | off | 762 (383) | 8.2% (0.81%) | — | — |

- **One Redis failure now costs about 400 payments above the limit instead of 750–800.** Repeats with one failure: 408, 411, 465; 5c with four failures: 1,551, 390 per failure. The worst repeat is 1,551 against 1,858 in the previous matrix and 37,036 before step 4a.
- **The remaining ~400 are the second burst.** The bucket in Redis does not see the payments let through locally, refills to 400 during the 5 seconds of the failure and lets them through at once after it. This can be removed if after a failure too a payment passes only when both Redis and the local bucket agree; the local one sees only part of the merchant's payments with the same limit, so it does not tighten the shared limit. The cost is the clock difference between the two buckets for a merchant that is exactly at the limit.
- **Run 6 is back at the "before" level, 762 ms.** The previous matrix gave 383 ms on the same code without the limiter: one more confirmation that the response time differs twofold between matrices even without changes to the code.
- **This time the first round of repeats is no slower than the others:** 1a is 146 ms, 1b and 1c are 140 and 122. So this difference between matrices is also the spread of the test setup, not a property of the first round.

### Redis and the local bucket decide together

The last part of step 4a:

- **While Redis is answering, a payment passes only if both buckets agree.** If Redis allowed it, the filter also takes a token from the local bucket; no token means 429. During a Redis failure only the local bucket decides. The Redis bucket that refilled during a failure no longer lets an extra burst through: its tokens go to payments that the local bucket did not let through.
- **The breaker's pause is 1 second instead of 5.** The shared limit comes back faster. While Redis does not respond, one trial request goes out per second per instance.
- **A failure logs what the process was doing.** How much of the 100 ms wait the process spent in GC, how many threads the pool had and how much work was waiting in the queue. A separate line says after how long Redis did respond.

The matrix of 9 Nov, 19:00–19:40, medians; in parentheses, the previous matrix, 17:51–18:30:

| Run | Payments/s | Hot | Limiter | p99 of the others, ms | Not sent | Above the limit | Redis failures |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | on | 147 (140) | 0% (0%) | — | 0 (0) |
| 2 | 1000 | 50% | on | 128 (126) | 0.13% (0%) | 0 (0) | 1 (1) |
| 3 | 1000 | 90% | on | 89 (84) | 0% (0%) | 0 (0) | 0 (0) |
| 4 | 1500 | — | on | 359 (277) | 1.2% (0.45%) | — | 37 (12) |
| 5 | 1500 | 90% | on | 117 (112) | 0.02% (0.04%) | 0 (465) | 1 (1) |
| 6 | 1500 | 90% | off | 253 (762) | 0.63% (8.2%) | — | — |

- **Above the limit: 0 in all 15 repeats with the limiter**, including five repeats of runs 2 and 5 in which Redis failed. In the previous matrix it was from 408 to 1,551 in four of six repeats.
- **The cost is 27–38 payments per run in the other direction.** The hot merchant got 24,362–24,373 payments of the 24,400 its bucket lets through; in the previous matrix, in 2a and 2b, where nothing passed above the limit, it was 24,397 and 24,394. This is the difference between the two buckets at the edge of the limit: the local one is refilled once every 100 ms and Redis continuously, and the local one sometimes rejects a payment that Redis has already allowed. Every such refusal leaves an extra token in the local bucket, so the rejections stop by themselves. The difference is the same in repeats with a failure and without one, about two portions of 20 tokens.
- **There are three times as many Redis failures in run 4: 37 against 12.** The failures themselves have not become more frequent; previously they were simply not visible: with a 5-second pause the next failure often fell within the pause and did not get into the log. In the previous matrix the lines came every 6–8 seconds: 5 seconds of pause and a few more seconds until the next failure.
- **Run 4 is slower: 359 ms against 277**, with 1.2% not sent against 0.45%. At the same time run 6 without the limiter is three times faster, 253 against 762, so this is mostly the spread of the test setup. But part of the difference may also come from the short pause: with a 5-second pause run 4 went without Redis for about 60 seconds out of 120, and now for about 37.

### Where the Redis timeouts at 1500 per second come from

From the new log lines, the matrix of 19:00–19:40. There are 132 failures: 111 in run 4, 7 in the warm-up, 14 in the other runs.

- **Redis always responds, only late.** All 132 calls that the limiter stopped waiting for got a response, and none failed with StackExchange.Redis's own timeout. For 114 it is known after how long: the median is 121 ms, 9 out of 10 are within 178 ms, and the longest is 462 ms.
- **GC has nothing to do with it.** During the 100 ms wait GC stopped the process in 19 failures out of 132, for 17–82 ms, and never for all 100.
- **The cause is the load on the laptop, not Redis.** Almost all the failures are in run 4, where all 1500 payments per second are accepted. Run 5 has just as many requests to Redis, but three quarters of them end in a quick 429, and there is one failure per repeat. At the moment of a failure the Payments.Api pool has 10–11 threads, and work is waiting in the queue: the median is 32 tasks, up to 287. The work goes on, but there is not enough processor: a laptop with 4 cores carries the whole test setup, and a Redis response waits its turn like everything else. The longest delays also affect the calls to the bank: in the same seconds there are bursts of 300 ms timeouts, up to 185 per second, and the bank emulator does not run in Docker.
- **These failures no longer harm the limit.** A second of the local limit on a single instance is the same limit. So the 100 ms timeout does not have to be increased: it bounds how long a payment waits for a Redis that has really hung.
- **Separately, a failure once every 5 minutes.** Almost all the failures outside run 4 fall at 5, 10, 15… minutes after the start of Payments.Api, to within a few seconds, in both matrices. This is the Npgsql connection pool, described below.

### A failure once every 5 minutes: the Npgsql connection pool

- **The whole platform slowed down, not Redis.** In the matrices of 17:51 and 19:00, at five-minute intervals after the start of Payments.Api (+5, +10, +15… minutes), for about a second, the matrix's own queries to Postgres took 15–55 ms instead of 1–3, those to Kafka 48–183 ms instead of 10–15, and the outbox held up to 220 rows for a second instead of the usual 10–50.
- **The cause is the pool cleanup in Npgsql.** Once every `Connection Idle Lifetime`, 300 seconds by default, Npgsql closes as many connections as were idle in the median of its samples; it takes a sample every 10 seconds. Under load these connections are needed again, and the pool opens them all at once. In a sandbox, exactly 5 minutes after the pool was opened, 11 of the 16 Payments.Api connections and one Ledger connection were reopened within 0.4 seconds. On Windows every Postgres connection is a new server process.
- **The fix is `Minimum Pool Size` equal to `Maximum Pool Size`**: 16 for Payments.Api, 8 for the Ledger. Npgsql does not close connections below the minimum. In the sandbox, after 5 minutes 40 seconds all the connections were still the ones opened at the start.
- **On the laptop the spikes disappeared.** In two series with a Redis pause (below), at the marks of +5 and +10 minutes Postgres answered the matrix in 1–9 ms and Kafka in 7–33 ms, and there were no Redis failures in those seconds.

### Two instances of Payments.Api

Two new matrix parameters. `--instances 2` starts a second instance on port 5101, and k6 sends requests to both in turn; the outbox and the search for stuck payments are handled by one of them, the one that took the leader lock. `--redis-pause 10` delays all commands to Redis for 10 seconds in the middle of every repeat (`CLIENT PAUSE`), like a hung Redis, in the same way in every repeat. Two series of 9 Nov, runs 2 and 5 with three repeats each, both with `--fresh`: 20:21–20:34 with one instance, 20:36–20:50 with two. Medians:

| Run | Payments/s | Hot | Instances | p99 of the others, ms | p99 of the hot one (201), ms | Hot merchant admitted, /s | Above the limit | Redis failures | Lag of the hot partition |
|---|---|---|---|---|---|---|---|---|---|
| 2 | 1000 | 50% | 1 | 123 | 135 | 203 | 0 | 1 | 151 |
| 2 | 1000 | 50% | 2 | 141 | 163 | 229 | 3,050 | 2 | 301 |
| 5 | 1500 | 90% | 1 | 112 | 143 | 204 | 51 | 1 | 53 |
| 5 | 1500 | 90% | 2 | 122 | 320 | 227 | 2,879 | 2 | 654 |

**Redis failures** with two instances are one line from each: one pause gave two lines.

- **With one instance the pause costs almost nothing:** from 0 to 83 above the limit per repeat, less than half a second of the limit. By the start of the failure the local bucket is as empty as the Redis bucket, and after the failure it does not let Redis pass the burst that built up during the pause.
- **With two it is about 3,000 per pause.** Each instance sees half of the payments that Redis let through, 100 per second with a refill of 200, so by the start of the failure its local bucket is full. The pause together with waiting for the trial request lasts about 10.2 seconds, and in that time each instance lets through its 400 and 200 per second more: about 4,900 together, while the limit is about 2,000. After the pause both buckets are empty but refill twice as fast as Redis, and let through about 200 more of its burst. That makes about 3,000; the medians are 3,050 and 2,879.
- **The repeats above the median had an extra failure.** In 2b (3,592) and 5b (3,477) Redis failed to respond once more outside the pause. While the buckets are full, a second of the local limit adds hundreds more payments: a burst and a second of the limit for every instance that got no answer from Redis.
- **The hot merchant and its partition pay, not the others.** The p99 of the others is 141 and 122 ms against 123 and 112 with one instance, and the thresholds were met in all repeats. More of the hot merchant's payments pass during the pause: its p99 in run 5 is 320 ms against 143, and the lag of its partition is 654 against 53.
- **This is the trade-off written down in `LocalMerchantLimiter`.** A bucket that follows Redis helps only if the instance sees all of the merchant's payments. With N ≥ 2 instances a failure of length T costs about N × burst + (N − 1) × limit × T.

**What else can be done:**
- Give the local bucket a share of the limit: 1/N of the limit and the burst for each of the N instances. Then during a failure they let through one limit together, and while Redis responds, each sees its share of the payments and follows Redis again. This requires knowing N: for example, every few seconds each instance leaves a mark in Redis as a key with a short TTL, and during a failure the last known number applies. The cost is uneven balancing: if a merchant's requests go mostly to one instance, its share becomes a bottleneck, and while Redis responds it will reject payments that Redis lets through.

## Step 5: merchant quotas

A large merchant has its own quota, which replaces the common limit: `RateLimiting:Merchant:Overrides` in `appsettings.json`, merchantId → rate and burst. The quotas are reread when the file changes, without a restart, and the rejections are marked with the attribute `quota`, `default` or `override`. The hot merchant was given a quota of 1000 per second and a burst of 2000 (`--hot-quota 1000`): the platform sustains about 1500 per second, and 500 is left for the others.

The matrix of 9 Nov, 23:22–23:48, with `--fresh`, runs 1, 3, 4 and 5 with three repeats each. Medians:

| Run | Payments/s | Hot | The platform accepts, /s | p99 of the others, ms | 429 for the hot one | Hot merchant admitted, /s | Lag: hot / other partitions |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | ≈ 1,000 | 167 | — | — | — / 125 |
| 3 | 1000 | 90% | ≈ 1,000 | 185 | 0% | 900 | 543 / 11 |
| 4 | 1500 | — | ≈ 1,500 | 265 | — | — | — / 230 |
| 5 | 1500 | 90% | ≈ 1,165 | 199 | 25% | 1,015 | 472 / 14 |

- **The hot merchant gets 429 only above its quota.** In run 3 it sends 900 per second, less than the quota, and has no 429 responses. In run 5 it sends 1,350 and 1,015 pass: 1000 per second and the burst of 2000 spread over 120 seconds. Above the quota: 0 in all repeats, and the other 49 merchants have not a single 429.
- **The neighbors notice the hot merchant no more than an even load of the same volume.** Run 3 accepts as much as run 1, and the p99 of the others is 185 ms against 167. Run 5 accepts about 1,165 per second, and its 199 ms lie between 167 at 1000 and 265 at 1500 without skew. The difference is smaller than the spread of the repeats: in 1c, without a hot merchant, p99 was 855 ms.
- **The cost of the quota is the load that the limit used to cut off.** With the common limit of 200 the platform accepted 300–350 payments per second in runs 3 and 5, and the p99 of the others was 84–126 ms. With the quota the hot merchant passes, and the platform works at its knee, as without skew.
- **The hot partition lags more than the others.** At 900–1000 events per second its lag reaches 472–543 messages (medians of the maximums), the others have 11–14, and the journal catches up within a second after the load. The experiment of step 7 starts from these numbers.
- **The series was run after a laptop reboot.** The previous series of the same evening ran on a laptop that had slowed down 3–10 times by the end of the day, even in runs without a hot merchant: there were 7,660 timeouts of bank calls against 979 here. It was not used in the comparison.

## Step 6: the bank fails for one merchant

The emulator answers 500 to every authorization of the hot merchant and serves the others as usual (`--bank-fails-hot`, `BANK_ERROR_MERCHANT` in the emulator). The load is run 3: 1000 payments per second, 90% to the hot merchant. The quota of 1000 per second (`--hot-quota 1000`) is needed so that all of its payments reach the bank. One repeat each with `--fresh`, 10 Nov: "before" is 00:33–00:36 on commit `0c0c6fa`, "after" is 00:37–00:40 on `11ddf30`.

Before step 6 all bank calls went through one resilience pipeline with one circuit breaker. After it, a merchant with its own quota has its own pipeline (`BankPipeline`), and the others share one.

| | 202 for the others | 202 for the hot one | p99 of the others, ms | Which breaker opened | Recovery |
|---|---|---|---|---|---|
| Before: one pipeline | 99.9% (11,972 of 11,987) | 100% | 10 | the shared one, 36 times | stands still: 15 "Bank unavailable" pauses, not a single payment processed |
| After: the hot one has its own | 0% (of 12,139) | 100% | 117 | only `merchant-1`, 36 times | declined 92,000 payments of the hot merchant |

Breaker openings are from the Payments.Api log over the warm-up and the run, about three minutes: once every 5 seconds, after each pause.

- **Before: a bank failure for one merchant stops everyone.** 90% of the calls are the hot merchant's failures, and the shared breaker (it opens at 50% failures) opens again almost immediately after every pause. The other 49 merchants get 202 for almost every payment although the bank serves them. Their p99 = 10 ms is a fast rejection without a bank call, not good performance.
- **Recovery stands still too.** The search for a decision went through the same breaker, and a recovery pass is cut short at the first payment without an answer. When the bank answers again, the other merchants' payments will be declined: the bank has not seen them. For the client this means a 202 and then a decline.
- **After: only the hot merchant's breaker opens.** The shared one never opened, the others have not a single 202, and the thresholds are met. The hot merchant gets 202 at once, without three attempts: its breaker is open.
- **Recovery works without pauses.** The search for a decision goes through the shared pipeline, the bank answers it with 404 (there is no decision), and the hot merchant's payments are declined: 92,000 by the end of the run.
- **The p99 of the others is 117 ms, less than the 185 in run 3 of step 5.** The hot merchant's payments do not reach the bank and are not captured: no outbox, no Kafka, no journal, only a write in `created` and a 202 response. The platform captures about 100 payments per second rather than 1000, but in parallel recovery declines hundreds per second.

## Step 7: a hot partition and one writer

The message key is merchantId, so the hot merchant's whole flow goes to one partition, and the group gives a partition entirely to one Ledger instance. The question: is the hot merchant limited by this one writer, and does a second instance help. With the ordinary batch of up to 500 payments the writer keeps up: at step 5 the hot partition lagged by no more than 543 messages. So here the writer is slowed down on purpose: `--ledger-batch 1` means one SQL command and one offset commit per payment.

Two series of 10 Nov, both with `--fresh`, runs 1 and 3 with one repeat of 60 seconds each, the hot merchant's quota 1000 per second, the matrix code at commit `ad8e35a`: 00:52–01:03 with one Ledger instance, 01:04–01:13 with two (`--ledgers 2`).

| Run | Ledger instances | Partitions of the instances: messages per second | Journal writes, peak /s | Hot partition writes, peak /s | Hot partition lag, max. | Lag of the other partitions, max. | Caught up in, s |
|---|---|---|---|---|---|---|---|
| 1, no skew | 1 | all 8: 981 | 353 | — | — | 8,641 | 154 |
| 1, no skew | 2 | 0–3: 477; 4–7: 502 | 621 | — | — | 8,105 | 82 |
| 3, hot 90% | 1 | all 8: 981 | 355 | 323 | 47,689 | 850 | 152 |
| 3, hot 90% | 2 | 0–3: 47; 4–7 with the hot 7: 933 | 346 | 331 | 47,377 | 904 | 175 |

**Writes, peak** is how far the committed offsets advanced over 10 seconds of samples, per second; while a partition lags, this is the speed of its writer.

- **An instance with a batch of one payment writes about 350 payments per second**, about 2.8 ms per payment, while 980 arrive. The lag grows in all four runs.
- **A second instance speeds an even load up 1.76 times:** 621 payments per second against 353, and the journal catches up in 82 seconds instead of 154. Not twofold: both instances share the laptop's processor, Postgres and Kafka.
- **A second instance does not help the hot merchant:** its partition is written at 331 per second against 323, and the lag is the same, about 47,000. Partition 7 went entirely to one instance. The other got partitions 0–3 and 47 messages per second: it was idle, and the whole journal was written no faster than with one instance.
- **The hot merchant delays its neighbors in the instance.** An instance writes all its partitions in one loop, in turn, and the messages of all its partitions come into one consumer queue. The messages of the other partitions wait there behind those of the hot one. With one instance all 7 other partitions lagged, by up to 850 messages. With two, only the three that share the instance with the hot one did (4–6, up to 904); 0–3 did not lag. The payments of these neighbors reached the journal together with the tail of the hot partition, up to 2.5–3 minutes after the end of the load. Isolation by partition works as long as the writer keeps up: the hot merchant has its own partition, but the write loop is shared.

### A salted key

The solution of step 7: for a large merchant, that is, a merchant with its own quota, the message key is `merchantId:n`, where n is the last byte of paymentId modulo 8 (`Topics.PaymentsCapturedKey`). The merchant's eight keys fall into eight different partitions: the librdkafka partitioner takes the CRC32 of the key modulo 8, and the keys differ only in the three lowest bits of the last byte. The Ledger writes to the merchant on the sub-account of its partition, `merchant:{id}:p{n}`, and the merchant's balance is the sum of the sub-accounts.

The same run with two Ledger instances and a batch of one payment, 10 Nov, 01:54–02:02, with `--fresh`, after a laptop reboot:

| Run | Key of the hot merchant | Partitions of the instances: messages per second | Journal writes, peak /s | Lag, max. | Caught up in, s |
|---|---|---|---|---|---|
| 1, no skew | — | 0–3: 482; 4–7: 497 | 595 | 8,092 | 92 |
| 3, hot 90% | merchantId (the series above) | 0–3: 47; 4–7 with the hot one: 933 | 346 | 47,377, one partition | 175 |
| 3, hot 90% | salted | 0–3: 489; 4–7: 490 | 627 | 6,617, all partitions equally | 85 |

![Lag by partition without salt and with salt](img/stage3-salt-lag.png)

- **With salt the hot merchant is written as fast as an even load:** 627 payments per second against 595 in run 1 of the same series. Without salt it is 346, 1.8 times slower. Both instances get half of the flow each, the lag is even across all eight partitions, and the journal catches up in 85 seconds instead of 175.
- **The cost is visible in the same table: all partitions lag.** Without salt, with two instances, partitions 0–3 did not lag at all. With salt every partition has a share of the hot merchant, and the neighbors in all partitions wait together with it. Salt trades isolation for throughput. The neighbors in an instance would be protected by writing the partitions in parallel, each with its own task, with paused fetching (`Pause`/`Resume` of the consumer) for a partition whose writer cannot keep up. This is [task 8](backlog.md).
- **The thresholds were met in both runs**, with the p99 of the others at 185 and 202 ms. The first attempt on the same night ran on a laptop that had slowed down: the p99 of run 1 was 349 ms, 1.5% of the payments were not sent, and Redis failed to answer the limiter 48 times. It was not used in the comparison, but the ratio of runs 3 and 1 in it was the same: 547 to 541.

## Stage 3 result: before and after

The final matrix of 10 Nov, 13:02–13:29, on commit `ade1645`, with `--fresh`: runs 1, 3, 4 and 5 with three repeats each, the hot merchant's quota 1000 per second, its key salted. Runs 2 and 6 (hot at 50% and without the limiter) measured the limiter before step 4a and are not part of the result. Medians of three repeats:

| Run | Payments/s | Hot | p99 of the others, ms: before → step 5 → result | Hot let through, /s: before → result | Lag, max., hot / other partitions: before → step 5 → result | Not sent, result | Thresholds, result |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | — | 181 → 167 → 202 | — | — / 116 → — / 125 → — / 92 | 0.21% | ok |
| 3 | 1000 | 90% | 93 → 185 → 209 | 203 → 900 | 32 / 6 → 543 / 11 → 80 / 92 | 0.11% | not met in 1 of 3 |
| 4 | 1500 | — | 460 → 265 → 369 | — | — / 267 → — / 230 → — / 226 | 1.3% | not met in 3 of 3 |
| 5 | 1500 | 90% | 126 → 199 → 211 | 204 → 1,015 | 101 / 16 → 472 / 14 → 80 / 92 | 0.11% | ok |

"Before" is the matrix of 8 Nov, before step 4a: a common limit of 200 per second for all merchants. "Step 5" is the matrix of 9 Nov: a quota of 1000 per second for the hot merchant, an unsalted key.

- **The criterion of the stage is met.** With 90% at the hot merchant, the p99 of the others and the journal lag are the same as under an even load of the same volume: 209 ms against 202, the lag of the other partitions 92 against 92, and the journal catches up within a second. The money adds up: `/invariants` is ok in all 12 repeats. Above the limit is 0, and no merchant has 202 responses.
- **429 only above the quota.** In run 3 the hot merchant sends 900 payments per second and gets no 429 responses. In run 5 it sends 1,350 and gets 429 for a quarter of the requests. So run 5 at 1500 per second is easier than run 4: the platform accepts about 1,165 payments per second, and the p99 of the others is 211 ms against 369.
- **The salt is visible with the ordinary batch too.** Without salt the hot partition lagged by up to 543 messages; now all partitions share its flow: the lag of each is up to 80–92, and the journal still catches up within a second. The cost is the same as at step 7: the lag of the other partitions grew from 11 to 92, that is, the events of the hot merchant's neighbors wait longer, although still for a fraction of a second. What this looks like with a slow writer is on the chart in the section "A salted key".
- **p99 "before" and "after" can be compared only in the runs without skew.** "Before", about 200 of the hot merchant's payments per second passed in runs 3 and 5, and the rest got a cheap 429. With the quota it passes completely in run 3 and by about three quarters in run 5, and the platform accepts 3–4 times more: 93 → 209 ms comes from the larger accepted load, it is not a deterioration. And runs 1 and 4 fluctuate from matrix to matrix more than the steps of the stage changed them: 181 → 167 → 202 and 460 → 265 → 369.
- **The spread of the repeats is larger than the difference of the medians.** The p99 of run 3 by repeat is 209, 134 and 466 ms: in 3c Redis failed to respond in time 7 times, and k6 did not send 2.7% of the payments. That of run 1 is 232, 202 and 118.
- **1500 per second without skew is still past the knee:** the thresholds were not met in any repeat of run 4, as before the stage.

### Repeat of 16 Nov

The same matrix (`--fresh --runs 1,3,4,5 --repeats 3 --hot-quota 1000`) six days later, after the work on the cluster: the code changes in that time are the Kafka client timeouts and the topic check in OutboxRelay, and with a healthy Kafka they hardly affect payment intake. The k3d cluster was stopped during the measurement (`k3d cluster stop highload`), and other applications were closed. Medians of three repeats:

| Run | Load | p99 of the others, ms: 10 Nov → 16 Nov | Lag, max.: 10 Nov → 16 Nov | Not sent, 16 Nov | Thresholds, 16 Nov |
|---|---|---|---|---|---|
| 1 | 1000/s, no skew | 202 → 124 | 92 → 61 | 0 | ok 3 of 3 |
| 3 | 1000/s, 90% to the hot one | 209 → 117 | 92 → 46 | 0 | ok 3 of 3 |
| 4 | 1500/s, no skew | 369 → 387 | 226 → 194 | ~1% | not met 3 of 3 |
| 5 | 1500/s, 90% to the hot one | 211 → 240 | 92 → 133 | ~0.1% | ok 3 of 3 |

- **The conclusions of the stage were confirmed.** With 90% at the hot merchant the p99 of the others is no worse than under an even load of the same volume; the hot one gets its whole quota (about 900 and 1,015 per second), the journal catches up within a second, and the money adds up in all 12 repeats.
- **At 1000 per second it is almost twice as good and more stable**: 115–128 ms by repeat against 134–466. The payment intake code is the same; the difference is in the laptop: without the k3d cluster and other applications the processor goes to the test setup. A test setup on one machine is more sensitive to background load than to most of the changes measured on it; only series taken under the same conditions are worth comparing.
- **The limit is the same.** 1500 per second without skew is past the knee: the thresholds were not met in any repeat, as on 10 Nov.

## How to reproduce

You need Postgres and `docker compose up -d`; the matrix starts the bank emulator and the services itself. **`--fresh` deletes data**: it truncates the tables of the `payments` and `ledger` databases and deletes the payment topics in Kafka, so run it only on test data:

```powershell
dotnet run --project load\Matrix -c Release -- --fresh --repeats 3

# A Redis pause of 10 seconds in every repeat: one Payments.Api instance, then two
dotnet run --project load\Matrix -c Release -- --fresh --runs 2,5 --repeats 3 --redis-pause 10
dotnet run --project load\Matrix -c Release -- --fresh --runs 2,5 --repeats 3 --redis-pause 10 --instances 2

# A quota of 1000 per second for the hot merchant, and runs without skew for comparison:
# step 5 on the code of step 5, the result of the stage on commit ade1645
dotnet run --project load\Matrix -c Release -- --fresh --runs 1,3,4,5 --repeats 3 --hot-quota 1000

# The bank fails for the hot merchant: "before" on commit 0c0c6fa, "after" on 11ddf30
dotnet run --project load\Matrix -c Release -- --fresh --runs 3 --repeats 1 --hot-quota 1000 --bank-fails-hot

# A slow Ledger writer: one instance, then two
dotnet run --project load\Matrix -c Release -- --fresh --runs 1,3 --repeats 1 --duration 60 --hot-quota 1000 --ledger-batch 1
dotnet run --project load\Matrix -c Release -- --fresh --runs 1,3 --repeats 1 --duration 60 --hot-quota 1000 --ledger-batch 1 --ledgers 2
```

The series "without salt" are on commit `ad8e35a`, and "with salt" on the code after `187fbce`: the salt is turned on by the hot merchant's quota (`--hot-quota`).

The result is `load\reports\matrix-<time>\table.md`, and next to it are the k6 results and charts, the outbox and lag samples by second and the service logs. The full matrix takes about 50 minutes, a series with a Redis pause about 18, a run of step 6 about 5, and each series of step 7 about 10.

# Index for finding stuck payments

Every 10 seconds `PaymentRecovery` looks for payments that have been in `created` for longer than 30 seconds: the bank did not answer for them. There was no index for this search, and it read the whole `payments` table, which always grows: there is no archiving. With 6 million rows such a search was already failing on `statement_timeout` (stage 3, "Test setup and method"). There is no simple index here: the sign of being "stuck" is `status`, and it changes for every payment. Three options were compared.

The matrix of 10 Nov with `--fresh` and `--prefill 5000000`: before the warm-up, 5 million captured payments one day old were written to `payments`, as on a laptop that has been running for several days. Runs 1 and 4 with three repeats each, medians:

| Variant | Series | Finding stuck payments | HOT updates: 1000 / 1500 per second | p99 of the others, ms: 1000 / 1500 per second | Not sent at 1500 per second | Searches failed on a timeout |
|---|---|---|---|---|---|---|
| No index: a scan of `payments` | 13:44–13:59 | 0.5–1.1 s, `Seq Scan` | 98.9 / 90.4% | 151 / 400 | 1.7% | 2 |
| A partial index `(created_at) WHERE status = 'created'` | 14:00–14:15 | 0.2 ms, `Index Scan` | 0 / 0% | 167 / 671 | 12% | 0 |
| The queue `pending_payments` | 14:55–15:10, `86e12bc` | 0.0–0.1 ms, `Index Scan` | 100 / 96.1% | 182 / 460 | 2.7% | 0 |

**Finding stuck payments** is recovery's select measured with `EXPLAIN ANALYZE` after every repeat; **HOT updates** are the share of status changes without new index entries, from `pg_stat_user_tables`.

- **Without an index the search reads the whole table.** With 5 million rows and no load it takes 0.5–1.1 seconds every 10 seconds. Under a load of 1500 per second it twice failed to fit into the 5 seconds of `statement_timeout`, and the recovery pass broke off. The time grows together with the table.
- **A partial index makes the search instant but intake slower.** Postgres also treats a column from the condition of a partial index as indexed, and not a single status change remained HOT: each writes new entries to the primary key and to `(merchant_id, idempotency_key)`. At 1000 per second this is hardly noticeable, 167 ms against 151. At 1500 p99 is 671 ms against 400, k6 did not send 12% of the payments against 1.7, and it got worse from repeat to repeat: 603, 671, 970 ms.
- **The queue keeps both the fast search and HOT.** A queue row is inserted with the same command as the payment and deleted with the same one that changes the status, and the search reads only the queue: the payments in progress, hundreds of rows. The cost is an insert and a delete in a small table for every payment: at 1500 per second p99 is 460 ms against 400 without an index, and 2.7% were not sent against 1.7. The series ran on the calmest test setup of the three (24 timeouts of bank calls against 176 and 305), so the difference is the cost of the queue rather than noise. At 1000 per second the difference is within the spread of the repeats: 135–200 ms against 139–167.
- **The queue was chosen.** Its cost is constant, while the cost of a table scan grows with the table and already breaks recovery at 5 million rows. The partial index costs more, and its cost grows from repeat to repeat.
- The first series of the queue, 14:35–14:51, right after a laptop reboot, was not used in the comparison: two bursts of bank call timeouts (482 of the series' 504, at 14:38–14:39 and 14:42–14:43) spoiled repeats 4a and 1b, up to 1062 and 832 ms. Its calm repeats 1c and 4c are 141 and 374 ms.

Payments that were stuck in `created` before the queue appeared are moved into it by `schema.sql` once, when it creates the table.

How to reproduce:

```powershell
# No index and a partial index: on commit 551767f, where the search still reads payments
dotnet run --project load\Matrix -c Release -- --fresh --prefill 5000000 --stale-index off --runs 1,4 --repeats 3
dotnet run --project load\Matrix -c Release -- --fresh --prefill 5000000 --stale-index on --runs 1,4 --repeats 3

# The queue pending_payments: on commit 86e12bc and later. --stale-index off removes the index of the previous series: --fresh does not touch indexes
dotnet run --project load\Matrix -c Release -- --fresh --prefill 5000000 --stale-index off --runs 1,4 --repeats 3
```

# The platform in Kubernetes (k3d)

The same code in a k3d cluster ([deploy/k8s](../deploy/k8s)): how many payments per second it sustains and what keeps it from sustaining more. The path of a payment got three more hops: k6 → Docker Desktop port forwarding → Traefik → Payments.Api, and from the pod to PostgreSQL on Windows through `host.docker.internal`, that is, through Docker Desktop again.

## In short

- **200 per second with a margin: p99 = 149 ms, no errors.** This is the working load for the stage 2 demonstrations: rolling update, self-healing, HPA.
- **The ceiling is about 420 per second, a third of the native setup's.** Beyond it only the latency grows: k6 hits 500 VUs, and by Little's law 500 / 422 ≈ 1.2 s.
- **A second Payments.Api replica added nothing: 421.6 per second against 422.1.** The pods burned more processor, 2.6 cores instead of 1.7, but there were no more payments. The limit is not the pod but the laptop: all three k3d nodes are containers on the same four cores.
- **The Ledger invariants hold here too.** Not a single error at any step, and after all runs `/invariants` is `ok`, 991,936 payments.
- **A rolling update under load goes without errors.** It used to be about 290 failed requests per rollout and hangs of up to 30 seconds; after separate probes and a `preStop` pause it is zero. A Postgres failure takes the pods out of the load balancing for the time of the failure instead of restarting them; the service survives a failure of Redis or Kafka without losses.
- **Losing a node with one of two replicas gives about 1% errors, a planned node drain gives zero.** At first a node crash cost 5.8% errors and 12,000 unsent payments: a 1 s connection timeout and 5 retries in Traefik and a second CoreDNS replica helped. A crash of the node with the only Traefik takes the whole service down: 72% errors with two healthy application replicas.

## Cluster and method

| | |
|---|---|
| Cluster | k3d (k3s in Docker Desktop, WSL2): 1 server + 2 agents; the nodes' resources are not limited, and they all share the laptop |
| Laptop | the same: i5-8250U, 4 cores / 8 threads, 24 GB |
| PostgreSQL | 15, native on Windows, port 5433; from the pods it is `host.docker.internal`, and in `pg_stat_activity` the connections appear to come from `127.0.0.1` |
| Kafka, Redis, dashboard | in the cluster (`kafka.yaml`, `redis.yaml`, `dashboard.yaml`) |
| Entry | Traefik k3s, `localhost:8080` (`ingress.yaml`) |
| Payments.Api, Ledger.Service | images `aspnet:10.0-noble-chiseled`, Release; one replica each unless stated otherwise; requests 250m CPU, no CPU limit |
| Bank | the Go emulator, by default: 50 ms + up to 20 ms, 2% declines |
| Load | [load/payments.js](../load/payments.js), `BASE_URL=http://localhost:8080`, 10,000 merchants with the default distribution of the script (merchant 1 gets about 10% of the payments), k6 on the same laptop |

The series of 14 Nov. Before every measurement there is a 30-second run as a warm-up. The difference from the native setup cannot be considered exact: the bank there was the same emulator, but the matrix ran 50 merchants, warmed up for 60 seconds and watched the priority of the Docker process itself.

## Results

| Payments.Api replicas | Traces | Target, /s | Actual, /s | p50, ms | p95, ms | p99, ms | Maximum, ms | Not sent | Errors |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 100%, no warm-up | 200 | 199 | 108 | 185 | 240 | 580 | 0.2% | 0 |
| 1 | 1% | 200 | 200 | 86 | 113 | 149 | 241 | 0 | 0 |
| 1 | 1% | 500 | 398 | 1,150 | 1,470 | 1,600 | 1,790 | 18% | 0 |
| 1 | 1% | 1000 | 422 | 1,150 | 1,320 | 1,390 | 1,470 | 57% | 0 |
| 2 | 1% | 500 | 393 | 791 | 2,570 | 2,760 | 3,250 | 19% | 0 |
| 2 | 1% | 1000 | 422 | 1,170 | 2,010 | 2,180 | 2,690 | 57% | 0 |

The runs at 500 payments/s in the table are also the warm-up before 1000, so their tail latencies are higher.

The processor during the 1000 step (`kubectl top`, cores):

| | 1 replica | 2 replicas |
|---|---|---|
| Payments.Api | 1.7 | 1.55 + 1.02 |
| Traefik | — (not recorded) | 1.0 |
| Bank emulator | 0.45 | 0.41 |
| Kafka | 0.12 | 0.19 |
| Redis | 0.15 | 0.09 |
| Ledger.Service | 0.06 | 0.11 |
| All k3d nodes together | — | 4.9 |

Windows Task Manager at the same step, two replicas: the processor is **96%** busy. Of this, the WSL2 virtual machine with the whole cluster (`VmmemWSL`) is 41.9%, the Claude application 18.2%, Docker Desktop Backend 8.1%, PostgreSQL 7.5%, Task Manager 5.5%, k6 3.8%. The percentages are of all 8 logical cores.

## What follows from this

- **Traces for every request cost more than everything else.** Going from 100% to 1%, together with a warm-up, lowered p95 at 200 per second from 185 to 113 ms, as in the native setup. The warm-up in the same pair of runs showed the cold start separately: p99 = 480 ms and 77 unsent payments right after the pods restarted.
- **The cluster accounts for about 25 ms of the 86 ms median.** The rest is the bank emulator, which answers in 50–70 ms.
- **The ceiling is set by the laptop, not the service.** The processor is 96% busy. The k3d nodes together took about 4.9 of the 8 logical cores, more than the i5-8250U has physical ones, while outside the cluster PostgreSQL, Docker Desktop, which copies the traffic into the virtual machine and back, and k6 itself were running at the same time. The second replica got its share of cores but not new cores: it took them from the first.
- **Every layer takes its share.** Payments.Api in a pod spends about 4 ms of processor time per payment, while the whole native platform sustained 1500 per second on the same processor. Traefik spends a whole core on 420 requests per second. Add the WSL2 virtual machine, the kubelet, containerd and two passes through Docker Desktop for every payment: at the entry and on the way to the database.
- **For production:** replicas and HPA add throughput only when the cluster has free resources or can add nodes. Scaling pods on one overloaded machine is useless, and the two identical ceilings here show it.
- **The cluster got less than half of the laptop's processor.** The cluster had 42%, the database and Docker Desktop another 16%, and almost a quarter went to unrelated processes: the Claude application (18%) and Task Manager itself (5.5%). A clean measurement means closed applications and no open Task Manager: the ceiling may rise a little, but not several times.
- **This time efficiency mode has nothing to do with it.** Both `com.docker.backend` processes ran with the priority `Normal` (`Get-Process com.docker.backend | Select-Object Name, PriorityClass`), and in Task Manager they have no efficiency mode icon, unlike the Docker Desktop application itself, Chrome and Claude. In the native setup this very process choked the Kafka traffic ([above](#the-asynchronous-part-why-the-journal-lags)); it is still worth checking before the next series: after a restart of Docker Desktop the mode may come back.

## Fault tolerance: probes and graceful shutdown

What Kubernetes does when a dependency fails or a new version is rolled out, before and after two changes:

- **Separate probes** (`Platform/HealthCheckEndpoints.cs`, `PostgresHealthCheck.cs`). `/health/live` checks nothing: the process is alive, and that is all. `/health/ready` checks only Postgres, without which a pod cannot serve a single request. Redis and Kafka are not in readiness: the limiter has a local bucket, payments have the outbox, and the service works without them. The Postgres check takes a connection from the service's pool, so it has a timeout of 2 s, and the probe considers the pod not ready only after three failures in a row. Plus a `startupProbe` with 60 seconds to start.
- **Graceful shutdown.** `preStop: sleep 5`: Kubernetes removes the pod from the Service and sends SIGTERM at the same time, while Traefik learns about it later and keeps sending requests for a while; the pod still serves them for 5 seconds. `terminationGracePeriodSeconds: 35` and `HostOptions.ShutdownTimeout` = 25 s give requests in progress and the background services enough time before SIGKILL.

### Rolling update under load

Payments.Api with two replicas, the second started right before the run, without a warm-up; 200 payments per second, 90 seconds, `kubectl rollout restart` at second 30.

| | Errors | p50, ms | p95, ms | p99, ms | Maximum, ms | Not sent |
|---|---|---|---|---|---|---|
| Before, repeat 1 (rollout by hand) | 284 (1.61%) | 116 | 277 | 2,480 | 30,070 | 372 |
| Before, repeat 2 | 293 (1.65%) | 125 | 313 | 2,210 | 30,050 | 295 |
| After: probes and graceful shutdown | **0** | 170 | 521 | 2,650 | 4,490 | 401 |
| After + ReadyToRun | **0** | 134 | 575 | 2,320 | 3,530 | 379 |

For comparison: without a rollout, on warmed-up pods, there are 0 errors and p99 = 149 ms.

- **The errors during a rollout come from a race with Traefik, and the pause closes it.** Before the changes about 290 requests per rollout went to a pod that was already stopping. The maximum of exactly 30 seconds is the default `terminationGracePeriodSeconds`: some requests hung on the terminating pod until Kubernetes killed it with SIGKILL.
- **The latency tail during the rollout remained.** p99 is about 2.3–2.6 s against 149 ms without a rollout. ReadyToRun did not change it (the difference is within the spread of the repeats), so JIT is not the cause. More likely it is the pod's start on a laptop that is 96% busy: a new pod opens 16 Postgres connections at once (`Minimum Pool Size` = 16), and on Windows each is a new server process; there are two such pods per rollout. A similar stall of the platform when Npgsql connections are reopened is described in the section [A failure once every 5 minutes](#a-failure-once-every-5-minutes-the-npgsql-connection-pool). Not checked.
- **ReadyToRun was kept:** it costs 10 MB of the image, and on a machine with a processor reserve a cold JIT is more noticeable than here.

### Dependency failures

| What failed | Before: liveness = readiness = `/health` with a Postgres check | After |
|---|---|---|
| PostgreSQL (the service stopped for ~2 min) | All pods of Payments.Api and Ledger.Service went to `Error` and `CrashLoopBackOff`, with 4–5 restarts each: liveness failed, and the service cannot start without the database. After the database came back, the pods took more than another minute to come up, one by one, in the pauses of `CrashLoopBackOff` | The pods are `0/1` after ~14 s and out of the load balancing, **0 restarts**. ~4 s after the database came back they are `1/1` again |
| Redis (`scale --replicas=0`) | — | Payments.Api `1/1`, a payment captured: the limiter works on the local bucket |
| Kafka (`scale --replicas=0`) | — | Payments.Api and Ledger.Service `1/1`, a payment captured; the event waits in the outbox, and the journal does not change. Kafka came back and the Ledger caught up: there is 1 more payment in the journal, and `/invariants` is `ok` |

- **Liveness must not check dependencies.** With liveness on the database, a Postgres failure turned into a crash of all pods and a minute of downtime after the database had already come back. With separate probes the same failure is a few seconds while the pod is out of the load balancing.
- **Readiness covers only what a pod cannot serve a request without.** Redis and Kafka in readiness would take the whole service down because of a dependency it can work without.

### Self-healing: a pod, a node, maintenance

What was added to the manifests: Payments.Api with two replicas on different nodes (`topologySpreadConstraints`), eviction from an unavailable node after 30 seconds instead of the default 5 minutes (`tolerations`), a `PodDisruptionBudget` with `minAvailable: 1`. All runs are 200 payments per second, with the scenario [load/node-failure.ps1](../load/node-failure.ps1).

**A pod killed** (`kubectl delete pod --grace-period=0 --force` at second 30, a run of 60 s): 101 errors (0.86%), maximum 2.56 s. These are the requests in progress and those Traefik managed to send before the pod disappeared from the Service. The replacement started at once.

**A node crashed** (`docker stop` of the container of a node with one of the two replicas at second 30, back after 90 s, a run of 150 s):

| Run | Traefik | CoreDNS | Errors | Not sent | p95 | Maximum | Pod replacement |
|---|---|---|---|---|---|---|---|
| 1 | default: 30 s to connect, no retries | 1, on the crashed node | 1045 (5.8%) | 12,018 | 30 s | 60 s | `CrashLoopBackOff` until the node came back |
| 2 | 2 s to connect, 3 attempts | 2 | 1230 (4.8%) | 4218 | 6.2 s | 19 s | ready after ~14 s |
| 3 | the same, repeat | 2 | 1412 (4.8%) | 533 | 4.4 s | 8.3 s | ready after ~7 s |
| 4 | 1 s to connect, 5 attempts | 2 | **339 (1.1%)** | 415 | 2.4 s | 7.5 s | ready after ~5 s |

- **A crashed node is worse than a killed pod, although the same single replica is lost.** A killed pod refuses a connection at once. A stopped node does not answer at all, and Kubernetes notices it only after 45–55 seconds (`NotReady`); all that time its pod stays in the load balancing. With Traefik's default connection timeout every request to it hung for 30 seconds; the hung requests took all 500 k6 VUs, and the live replica was idle: hence the 12,000 unsent payments.
- **A single CoreDNS is a point of failure for the whole cluster.** It lived on the crashed node, and by default it is evicted after 5 minutes. The replacement Payments.Api pod started on another node and crashed on the very first step, applying the schema: `host.docker.internal` did not resolve. With two CoreDNS replicas on different nodes the replacement is ready in seconds.
- **A short timeout and a retry on another pod** (`deploy/k8s/traefik.yaml`). It is safe to retry `POST /payments` because of `Idempotency-Key`: if the first request did arrive after all, the retry returns the same payment.
- **Three attempts are not enough: a retry goes through the same load balancer and may pick the dead pod again.** Traefik's counters in run 3: 9337 attempts ended with 504 (no connection within 2 s), and 1412 errors reached the client, the share of requests for which all three attempts hit the dead pod, about 1 in 4 with two replicas. With five attempts it is 1 in 16: run 4 has just as many failed attempts (9501) but 339 errors.
- **The remaining 1% or so is the time while Kubernetes does not know about the loss of the node.** Retries cannot remove it: that takes active backend checks on the load balancer or faster node detection (`node-monitor-grace-period`), at the cost of false alarms.
- The `tolerations` of 30 seconds work: the pod was evicted ~30 s after `NotReady`.

**A planned node drain** (`kubectl drain` at second 30): **0 errors**, p95 = 720 ms, maximum 3.6 s; Traefik's counters have not a single failed attempt. The `drain` took 14 seconds: the pod was stopped with the `preStop` pause, as in a rollout, and CoreDNS was evicted along with it, with the second replica keeping DNS alive. The same departure of a node, but with a warning: 0 errors against 339.

**A PDB with one replica** (without load): `ALLOWED DISRUPTIONS` = 0, and `kubectl drain` got `Cannot evict pod as it would violate the pod's disruption budget` six times in 30 seconds and gave up. `minAvailable: 1` without a spare replica makes a node impossible to take out for maintenance. A PDB does not protect against a node crash at all: it limits only voluntary evictions.

**A node with single instances**, Traefik and the bank emulator: **21,344 errors out of 29,827 (71.6%)**, about 107 seconds out of 150 without service. Both Payments.Api replicas were fine all that time, one on a live node, the other recreated within 6 seconds, but there was no way to reach them. Traefik and the emulator are evicted after 5 minutes by default and the node was down for 90 seconds, so they did not move anywhere and came back together with it; the service started working about 15 seconds after the node was started. The errors are fast, though: `EOF`, with a median response of 2.6 ms.

- **Fault tolerance equals the weakest link on the path of a request.** Application replicas give nothing as long as there is only one entry to the cluster.
- **What is still single in the cluster and what is done about it in production.** Traefik: two replicas on different nodes, which is simple for a stateless proxy. The bank emulator keeps its decisions in memory: it needs shared storage first. Kafka: one broker with a `local-path` volume tied to a node; it will not move to another node and needs a cluster of three brokers with replication. The control plane is one server.

### Autoscaling (HPA)

`deploy/k8s/hpa.yaml`: Payments.Api from 2 to 4 replicas, with a target of 70% CPU of the pod's `requests` (250m). Up at once; down after a minute of low load, one pod every 30 seconds. The Deployment manifest has no replica count: otherwise every `kubectl apply` would reset it. The run: 200 payments per second, 3 minutes.

| Moment | CPU of the target | Replicas |
|---|---|---|
| Before the load | 4–9% | 2 |
| The first decision under load (after ~15 s) | 345% | **2 → 4**, straight to the ceiling |
| Under load, 3 minutes | 215–494% | 4 |
| A minute after the load | 4% | 4: the stabilization window |
| Another 30 seconds | 4–5% | **4 → 3 → 2** |

Errors: 0 of 35,569, p95 = 447 ms, p99 = 1.53 s: the two new pods got traffic only after readiness.

- **HPA hit `maxReplicas`, and the load did not fall below 215%.** HPA wanted about ten replicas: in this cluster a new pod adds not a processor but one more claimant to the same four cores, the same conclusion as from the [measurement with two replicas](#results). In the cloud HPA adds capacity together with the cluster autoscaler, which adds nodes.
- **The replica ceiling is set by the database, not the cluster.** Each replica holds 16 Postgres connections (`Minimum Pool Size` = `Maximum Pool Size`): 4 replicas are 64 connections. Going higher takes a smaller pool per replica or PgBouncer between the pods and the database.

## How to reproduce

The platform is set up by [deploy/k8s/README.md](../deploy/k8s/README.md). Then:

```powershell
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=30s load/payments.js    # warm-up
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=60s load/payments.js

k6 run -e BASE_URL=http://localhost:8080 -e RATE=500  -e DURATION=30s load/payments.js   # warm-up and a step
k6 run -e BASE_URL=http://localhost:8080 -e RATE=1000 -e DURATION=60s load/payments.js

# Two replicas: before the warm-up
kubectl -n highload scale deployment/payments-api --replicas=2

# The processor: in a second window, while the 1000 step is running
kubectl top nodes
kubectl -n kube-system top pods
kubectl -n highload top pods
```

A rolling update under load:

```powershell
kubectl -n highload scale deployment/payments-api --replicas=1
kubectl -n highload rollout status deployment/payments-api
kubectl -n highload scale deployment/payments-api --replicas=2
kubectl -n highload rollout status deployment/payments-api

$rollout = Start-Job {
  Start-Sleep 30
  kubectl -n highload rollout restart deployment/payments-api
  kubectl -n highload rollout status deployment/payments-api --timeout=120s
}
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=90s load/payments.js
Receive-Job $rollout -Wait; Remove-Job $rollout
```

A node crash and a planned drain: the script itself puts a Payments.Api replica on the right node, applies the load, writes the timeline of nodes and pods, and counts Traefik's attempts by response code:

```powershell
kubectl -n kube-system scale deployment/coredns --replicas=2    # and check that the replicas are on different nodes
.\load\node-failure.ps1 -Log node-failure.log                   # docker stop of node agent-1 at second 30
.\load\node-failure.ps1 -Mode Drain -Log drain.log              # kubectl drain instead of a stop
.\load\node-failure.ps1 -Node k3d-highload-agent-0              # another node: first look at what lives on it
kubectl get pods -A -o wide
```

Autoscaling, in two windows:

```powershell
kubectl -n highload get hpa payments-api -w
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=180s load/payments.js
```

Dependency failures:

```powershell
Stop-Service postgresql-15          # as administrator; then Start-Service postgresql-15
# The stage 2 manifests, commit 8e16940. The current cluster has Redis with Sentinel and Kafka under Strimzi.
kubectl -n highload scale deployment/redis --replicas=0        # then --replicas=1
kubectl -n highload scale statefulset/kafka --replicas=0       # then --replicas=1
kubectl -n highload get pods -w
```

# Stage 4: antifraud, first measurement

How many checks per second the antifraud service sustains by itself, without Payments.Api: k6 → `POST /v1/checks` → Redis. The criterion of the stage is a p99 of at most 20 ms at 1000 checks per second. This is an exploratory measurement on native Windows: it showed what limits the service and how the environment distorts the numbers, but it is too early to judge the criterion by it. The measurement in Linux containers, from which conclusions are drawn, is in the next section, "Stage 4: antifraud, second measurement on Linux".

## In short

- **One uvicorn process sustains about 450 checks per second.** It meets the criterion p99 ≤ 20 ms up to 200–250 per second: at 200 p99 = 9.7 ms. The knee is between 300 and 400: beyond it the queue in the event loop grows, and the response time goes straight to hundreds of milliseconds.
- **Four processes sustain about 860 per second, 1.9 times more, not 4.** The antifraud processes, k6, Redis and Docker share the laptop's four cores. At 600 per second p99 = 84 ms: the criterion is not met.
- **On native Windows the criterion of the stage is not met in any configuration, but this setup does not measure it reliably either:** the Windows clock coarsens the timeouts, there is no `uvloop`, several uvicorn processes start unreliably, and the load generator is on the same processor. The next measurement is the antifraud service in a Linux container next to Redis, as in the cluster.
- **The 20 ms Redis timeout on Windows gave failures almost without load.** At 100 checks per second 40% of the responses were 503, although a whole request took 6 ms on average. With a 500 ms timeout at the same load there was not a single failure and p99 = 8.9 ms.
- **Redis memory is about 650 bytes per check** while the window counter is alive. A series of matrix runs of 1.5–2 million payments is on the order of 0.5–1 GB: before task 7 our Redis needs a memory limit or a short retention of decisions.

## Test setup and method

| | |
|---|---|
| Laptop | the same: i5-8250U, 4 cores / 8 threads, 24 GB, Windows 11 |
| Antifraud | native on Windows: Python 3.12, uvicorn, `--log-level warning`; 1 or 4 processes (`--workers`) |
| Redis | 7.4 in Docker Desktop (`docker compose`), without saving to disk; the priority of `com.docker.backend` is `Normal` |
| Load | [load/antifraud.js](../load/antifraud.js) through [load/antifraud-ladder.ps1](../load/antifraud-ladder.ps1): an open model, 10,000 merchants evenly, so the velocity rule does not trigger and all decisions are `allow` |
| Steps | 30 seconds, with a 15-second warm-up before the first; Redis is cleared before every step |

The series of 21 Nov, one run per step: the spread was not assessed. The 400 step with one process ran twice and gave a p99 of 170 and 541 ms: at the knee the spread is large.

## The 20 ms timeout on Windows

The antifraud service considers Redis unavailable if it did not respond within `ANTIFRAUD_REDIS_TIMEOUT_MS`, 20 ms by default, and answers 503. For Payments.Api this is the outcome "unknown".

| Load, /s | 20 ms timeout: 503 / p99 | 500 ms timeout: 503 / p99 / max |
|---|---|---|
| 100 | 40% / 18 ms | 0% / 8.9 ms / 16 ms |
| 200 | 27% / 27 ms | 0% / 9.7 ms / 28 ms |
| 300 | 62% / 182 ms | 0% / 35 ms / 121 ms |

- **Redis responds quickly.** With a 500 ms timeout a whole request, with several Redis calls, takes 5–6 ms on average. The failures at 20 ms are not a slow Redis.
- **The priority of the Docker process has nothing to do with it:** `com.docker.backend`, which listens on port 6379, ran with the priority `Normal`.
- **The likely cause is the granularity of the Windows clock.** Timers and `time.monotonic()` there move in steps of about 15.6 ms, and `asyncio` counts timeouts in these steps. A 20 ms timeout is one or two ticks: a call that started before a tick may "last" 31 ms although it really took 2. This is a hypothesis, but it explains the main thing: an almost idle service answers 503, and with a margin in the timeout there are no failures. On Linux, in the cluster, there is no such coarsening; to check it, repeat the measurement in a container.
- **Under overload the timeout turns into a failure for everyone.** In the first run, with a 20 ms timeout, at 400 per second and more, 99–100% of the checks got 503. The timeout is counted inside the same overloaded event loop: the Redis response arrived long ago, but the process gets to it too late. The protection "Redis is down, answer quickly" itself produces failures.

The rest of this section covers runs with a 500 ms timeout.

## Results

**One process:**

| Load, /s | Processed, /s | p50 | p95 | p99 | Not sent by k6, /s |
|---|---|---|---|---|---|
| 100 | 100 | 5.5 ms | 7.5 ms | 8.9 ms | 0 |
| 200 | 200 | 4.9 ms | 8.2 ms | 9.7 ms | 0 |
| 300 | 300 | 5.4 ms | 10 ms | 35 ms | 0 |
| 400 | ~395 | 16–82 ms | 114–482 ms | 170–541 ms | 2–5 |
| 500 | 458 | 623 ms | 739 ms | 763 ms | 41 |
| 600 | 452 | 649 ms | 735 ms | 1.1 s | 146 |

**Four processes:**

| Load, /s | Processed, /s | p50 | p95 | p99 | Not sent by k6, /s |
|---|---|---|---|---|---|
| 600 | 596 | 10.5 ms | 25 ms | 84 ms | 3.7 |
| 1000 | 845 | 330 ms | 414 ms | 468 ms | 154 |
| 1500 | 868 | 341 ms | 415 ms | 459 ms | 628 |

Not a single 503 at any step. Above the ceiling the service does not reject anything but builds up a queue: k6 cannot send in time, and the response time grows to hundreds of milliseconds.

**Redis memory.** At the 1000 step with four processes 25,353 checks left 64,566 keys and 16.6 MB: about 2.5 keys and 650 bytes per check. The keys are the decision (`af:decision:*`, lives for a day), the mark of the payment in the window (`af:counted:*`, two windows, 2 minutes) and the merchant's counter for the window. After 2 minutes mostly the decision remains, about a third of the keys.

## What follows from this

- **For the client in Payments.Api.** Below the knee an attempt of 50 ms is enough with a large margin: p99 is about 10 ms. Above the knee any check takes longer than 50 ms, and all checks become "unknown": the saga goes to fail open or leaves the payment in `authorized`. So the antifraud service needs spare capacity: several processes or pods for the expected load.
- **It is better to reject overload than to accumulate it.** Now at 1500 per second there is not a single 503 but also not a single answer within 50 ms: Payments.Api will not get a single check in time. A limit on concurrent requests with a quick 503 above it would keep part of the checks within the budget and tell the rest "unknown" within a millisecond.
- **A timeout of a few milliseconds requires a precise clock and an event loop that is not loaded.** For local measurements on Windows use `ANTIFRAUD_REDIS_TIMEOUT_MS=500`. The value for the cluster comes from the measurement on Linux.
- **Redis memory for decisions:** a limit or a retention time before matrix runs with `--antifraud`.

## Limitations of the measurement

- **Windows instead of Linux:** a clock with a step of about 15.6 ms, no `uvloop`, `asyncio` on Proactor.
- **Several uvicorn processes start unreliably on Windows:** one of four crashed at startup with `WinError 10022` on `sock.listen`, and uvicorn restarted it. It was not checked that all four were accepting connections during the run.
- **k6, Redis and Docker on the same four cores;** the processor load was not recorded.
- **One run per step.**

## How to reproduce

```powershell
docker compose up -d redis
cd src\antifraud-service
uv sync
$env:ANTIFRAUD_REDIS_TIMEOUT_MS = "500"
uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1 --log-level warning
```

In a second window, from the repository root:

```powershell
powershell -ExecutionPolicy Bypass -File load\antifraud-ladder.ps1 -Label workers-1 -Duration 30s -Rates "100,200,300,400,500,600"
# After restarting uvicorn with --workers 4:
powershell -ExecutionPolicy Bypass -File load\antifraud-ladder.ps1 -Label workers-4 -Duration 30s -Rates "600,1000,1500"
# How many uvicorn processes are alive:
(Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object CommandLine -match 'multiprocessing').Count
```

Without `ANTIFRAUD_REDIS_TIMEOUT_MS` you get the 20 ms timeout and the false 503s from the table above. `--log-level warning` is mandatory: at the `info` level uvicorn writes a line for every request, and the measurement would show the console rather than the service.

# Stage 4: antifraud, second measurement on Linux

The same question, how many checks per second the antifraud service sustains, but on a machine without Windows between the parts: the service, Redis and k6 run in Linux containers on one network, as in the cluster. The measurement is taken by [load/AntifraudBench](../load/AntifraudBench) with one command.

## In short

- **Four processes sustain 600 checks per second with p99 = 6 ms; the criterion "p99 ≤ 20 ms at 1000 per second" is not met on the laptop: p99 is 55 ms, with 26 and 84 in the repeats.** At 1000 per second the antifraud service takes 3.25 cores, k6 1.07 and Redis 0.33: 4.65 cores on 4 physical ones. The limit is the laptop, not the service.
- **One check costs 2–3 ms of processor time, and one process sustains about 550 checks per second.** The service scales with processes almost linearly as long as there are free cores: 550 → 940 → more than 1000 per second. 1000 per second with a margin needs about four cores: in the cluster, four pods with one process each.
- **Beyond its capacity the service collapses rather than degrades.** At 1500 per second four processes answered 1463 requests per second, but 95% of them were 503: about 70 useful answers per second, 14 times fewer than at 1000. The same with one and two processes. The cause is the Redis timeout, which is counted inside the overloaded event loop. **Limiting concurrent requests cures this:** with it, one process at 1500 per second gives 340 decisions per second instead of 17–28, without a single Redis timeout.
- **The hypothesis about the Windows clock was confirmed.** With the same 20 ms timeout, on Linux at 300 checks per second there are no false 503s; on Windows at 100 per second there were 40%.
- **Redis is not the bottleneck:** 10–33% of one core. Memory is about 620 bytes per check, as in the first measurement.

## Test setup and method

| | |
|---|---|
| Laptop | the same: i5-8250U, 4 cores / 8 threads, 24 GB, Windows 11; Docker Desktop on WSL2 |
| Antifraud | an image from the [Dockerfile](../src/antifraud-service/Dockerfile), a Linux container without a processor limit; uvicorn with 1, 2 or 4 processes, `--log-level warning`; `ANTIFRAUD_REDIS_TIMEOUT_MS` = 20, as in the cluster |
| Redis | 7.4 from `docker compose`, on the same network; the service calls it by container name |
| Load | k6 2.2.0 in a container on the same network, [load/antifraud.js](../load/antifraud.js): an open model, 10,000 merchants evenly, all decisions `allow` |
| Steps | 300, 600, 1000, 1500 per second, 30 seconds each, two repeats each; a 15-second warm-up after every container start; Redis is cleared before every repeat |
| Processor | `docker stats` once a second, the median for the step; 100% is one core |

Before every series the bench waits until `/healthz` responds and `docker top` shows all uvicorn processes: the first measurement's question "were all the processes working" is closed here. The series of 21 Nov.

The criterion in the table is a p99 of at most 20 ms, fewer than 1% errors and less than 1% of the checks not sent.

## Results

Medians of two repeats:

| Processes | Load, /s | Processed, /s | p50, ms | p95, ms | p99, ms | Errors | Not sent, /s | Antifraud CPU | CPU Redis | CPU k6 | Criterion |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 300 | 300 | 2.5 | 4.8 | 23.9 | 0% | 0 | 57% | 10% | 33% | no |
| 1 | 600 | 517 | 403 | 504 | 556 | 89.7% | 77 | 113% | 7% | 46% | no |
| 1 | 1000 | 556 | 494 | 698 | 946 | 94.1% | 428 | 116% | 6% | 50% | no |
| 1 | 1500 | 553 | 486 | 749 | 1153 | 95.9% | 925 | 114% | 6% | 47% | no |
| 2 | 300 | 300 | 2.6 | 3.9 | 10.3 | < 0.1% | 0 | 60% | 10% | 33% | yes |
| 2 | 600 | 599 | 3.2 | 13.7 | 73.4 | 0.2% | 0.6 | 145% | 21% | 63% | no |
| 2 | 1000 | 947 | 252 | 350 | 390 | 95.4% | 47 | 244% | 6% | 111% | no |
| 2 | 1500 | 931 | 298 | 471 | 596 | 98.9% | 556 | 239% | 5% | 105% | no |
| 4 | 300 | 300 | 2.7 | 4.2 | 8.3 | < 0.1% | 0 | 60% | 10% | 33% | yes |
| 4 | 600 | 600 | 3.0 | 4.2 | 5.9 | 0% | 0 | 147% | 21% | 64% | yes |
| 4 | 1000 | 998 | 4.8 | 21.3 | 55.2 | 0.1% | 1.3 | 325% | 33% | 107% | no |
| 4 | 1500 | 1463 | 165 | 213 | 242 | 95.1% | 28 | 414% | 8% | 146% | no |

Almost all the errors are 503: Redis did not respond within 20 ms. With four processes at 1000 per second the p99 of the repeats is 26 and 84 ms: near the limit the spread is large.

**Comparison with the first measurement, one process:**

| Load, /s | Windows, 500 ms timeout | Linux, 20 ms timeout |
|---|---|---|
| 200 | p99 9.7 ms | p99 5.1 ms (a check of the bench, one run) |
| 300 | p99 35 ms | p99 24 ms |
| 400 | p99 170–541 ms, k6 could not send in time | p99 52 ms, 2 responses of 503 out of 12,000 (a check of the bench) |
| Limit | about 450 per second | about 550 per second |

## The cost of a check and scaling

| Processes, load | Antifraud CPU | Processor time per check |
|---|---|---|
| 1, 300/s | 0.57 of a core | 1.9 ms |
| 4, 600/s | 1.47 cores | 2.5 ms |
| 4, 1000/s | 3.25 cores | 3.3 ms |

- **The closer to the laptop's limit, the more expensive a check is:** hyperthreads share physical cores, and k6 and Redis take their 1.4 cores. On a free machine the guideline is about 2 ms of processor time per check, that is, about 500 checks per second per core.
- **One Python process hits one core.** A median of 113–118% for one process is the core of the event loop and a little work outside the GIL (the network, parsing JSON in C). It cannot take more, however many cores there are.
- **The service scales with processes almost linearly:** the limit is 550 → 940 → more than 1000 per second with 1, 2 and 4 processes. At 1500 per second four processes answered 1463 requests per second: in cores the limit is almost 4 times that of one process. Beyond that the whole laptop runs out.

## Collapse beyond capacity

Useful throughput is the checks per second that got a decision:

| Processes | Below the limit | Above the limit |
|---|---|---|
| 1 | 300 per second at 300 | about 53 per second at 600 |
| 2 | 599 per second at 600 | about 44 per second at 1000 |
| 4 | 997 per second at 1000 | about 72 per second at 1500 |

An overloaded service does not give as many decisions as it can but slides almost to zero: this is congestion collapse.

- **The mechanism.** More requests arrive than the processor can handle, and they build up in the event loop queue. Every request still reaches Redis, but the process gets to its response later than 20 ms: the timeout fires, and the request gets 503. The work is done and the answer is thrown away. The higher the overload, the larger the share of the processor spent on requests that are lost in advance.
- **Why this matters for the saga.** For Payments.Api a 503 is the outcome "unknown": small payments pass without a check (fail open), and large ones stay in `authorized`. The collapse happens exactly when the load is highest, and the check disappears for almost all payments at once.
- **How it is cured: admission control.** Limit the number of concurrent requests in a process and answer 503 at once above the limit, without calling Redis. The accepted requests then fit into the budget, the useful throughput beyond the limit stays near capacity, and only the excess gets "unknown", in a millisecond rather than after hundreds of them.

### Admission control: before and after

Done in [admission.py](../src/antifraud-service/antifraud/admission.py): a process takes no more than `ANTIFRAUD_MAX_IN_FLIGHT` checks at once, 8 by default, and the next one gets 503 `{"error": "overloaded"}` before its body is parsed and without Redis. `/healthz` is not subject to the limit. Why 8: a check costs about 2 ms of processor time, so eight checks wait for each other for no more than ~16 ms, within the Redis timeout and the 50 ms attempt of Payments.Api.

Two series in a row, 21 Nov, on one image: "before" with `--max-in-flight 0`, the limit off, and "after" with the default limit. The rest is as in the second measurement, two repeats each; the tables show both repeats.

**One process:**

| Load, /s | Decisions per second before | Decisions per second after | Rejected after | p99 after | Redis timeouts before / after |
|---|---|---|---|---|---|
| 600 | 3 and 182 | 451 and 457 | 24%, all `overloaded` | 29 ms | 14,440 and 12,234 / 0 |
| 1000 | 5 and 26 | 402 and 403 | 60%, all `overloaded` | 32 ms | 15,795 and 16,509 / 0 |
| 1500 | 17 and 28 | 333 and 340 | 78%, all `overloaded` | 36–37 ms | 15,522 and 16,431 / 0 |

- **The useful throughput grew 15–80 times.** And it became stable: without the limit, repeats of one step gave 3 and 182 decisions per second, which is what a collapse looks like; with the limit, 451 and 457.
- **Not a single Redis timeout with the limit.** All rejections are quick `overloaded`, and the accepted checks fit into the budget: p99 30–37 ms against 430–1560 ms without the limit.
- **The degradation is linear, and its cost can be calculated.** From the two steps with a fully occupied core (402 decisions and 597 rejections at 1000 per second, 337 and 1160 at 1500), a check costs about 2.1 ms of processor time and a rejection about 0.25 ms, 9 times cheaper. Hence the fall 455 → 402 → 337 decisions per second: part of the core goes to rejecting the excess. The limit of one process without rejections is about 470 decisions per second; at 600 per second the process gives 455, 97% of the limit: for one process the limit of 8 loses almost no capacity.

**Four processes:**

| Load, /s | Decisions per second before | Decisions per second after | Rejected after | p99 before | p99 after | k6 CPU before / after |
|---|---|---|---|---|---|---|
| 600 | 600 and 597 | 600 and 600 | 0 | 6 and 17 ms | 7 and 6 ms | 0.6 / 0.6 of a core |
| 1000 | 998 and 1000 | 999 and 999 | 0.05–0.1% | 58 and 30 ms | 26 and 24 ms | 1.1 / 1.1 cores |
| 1500 | 56 and 71 | 367 and 431 | 70–73% | 246 and 244 ms | 324 and 202 ms | 1.5 / 2.4–3.8 cores |

- **At 1000 per second the limit hardly intervenes:** 0.05–0.1% of the checks were rejected, and p99 is slightly more even.
- **At 1500 per second there are 6 times more decisions, but not about a thousand, because the laptop ran out.** Getting quick answers, k6 itself began to send and process more and took 2.4–3.8 cores instead of 1.5. Together with four antifraud processes this is more than eight logical cores: a few Redis timeouts (1800–2700 per step) and unsent requests came back. A clean measurement of four processes beyond the limit is possible only with the load generator on another machine.

**Result.** The collapse is eliminated and the mechanism confirmed: without the limit, overload turns into Redis timeouts for almost every check; with it, into quick rejections of the excess, while decisions keep coming near the service's capacity. For the saga this means that when the antifraud service is overloaded, only the excess gets "unknown", rather than almost every payment, and gets it within milliseconds.

## What follows from this

- **The antifraud service's capacity in the cluster:** about four pods with one process each for 1000 checks per second with a margin, on cores that are not shared with the load generator and the rest of the platform. On a laptop with k3d, where all pods share the same four cores, even four pods will not give 1000 per second.
- **The 20 ms Redis timeout does not give false failures on Linux.** The guideline for the cluster; on Windows, for local measurements, use 500 ms.
- **Admission control was done before the antifraud service was built into the payment path (task 5):** without it an overload of the antifraud service turned into "unknown" for almost every payment; with it, only for the excess. The limit in the cluster is the same: 8 per process, and there is one process per pod.
- **The criterion of the stage is confirmed on this laptop at 600 per second**, and at 1000 only on a machine where another processor generates the load.

## Limitations of the measurement

- **k6, Redis and the antifraud service on the same four cores.** The higher the load, the more processor k6 takes: 1.5 cores at 1500 per second.
- **Two repeats per step.** Near the limit the spread is large: p99 26 and 84 ms at one step.
- **No processor limit on the container.** A pod with a limit behaves differently because of CFS quotas; the bench has `--cpus` for such a measurement.
- **The velocity rule does not trigger:** all checks are `allow`. The `deny` branch does the same work in Redis but was not measured in this series.

## How to reproduce

With Docker Desktop running, from the repository root. It is better to stop the k3d cluster: it shares the same cores.

```powershell
k3d cluster stop highload
dotnet run --project load\AntifraudBench -c Release                      # 1, 2 and 4 processes × 300, 600, 1000, 1500 × 2 repeats, about 20 minutes
dotnet run --project load\AntifraudBench -c Release -- --no-build        # the same image, without a rebuild
dotnet run --project load\AntifraudBench -c Release -- --workers 4 --rates 1000,1500 --repeats 3
dotnet run --project load\AntifraudBench -- --help

# Admission control: before and after
dotnet run --project load\AntifraudBench -c Release -- --workers 1,4 --rates 600,1000,1500 --max-in-flight 0
dotnet run --project load\AntifraudBench -c Release -- --workers 1,4 --rates 600,1000,1500 --no-build
```

The result is `load\reports\antifraud-bench-<time>\table.md`; next to it are the k6 JSON and HTML charts for every step and the antifraud logs.

# Stage 4: the antifraud service in the payment path in the Kubernetes cluster

The first load on the saga in the cluster: Payments.Api calls the antifraud service after the bank has approved a payment. The load came from the preflight check of the saga drills ([load/SagaDrill](../load/SagaDrill)), 50 payments per second. All of its checks at that time passed, yet the table of values showed that the antifraud service made almost no decisions. The check "the antifraud service responds" was added to the preflight after this.

## In short

- **With a budget of 50 ms per attempt, 30–92% of the checks were left without a decision, and 15–45% of the checks ended in fail open, that is, the payment was captured without a decision. With a budget of 150 ms the figures are 0.1% and 0.** The antifraud service was working all along: of 2,725 attempts in 10 minutes 1,234 were cut off by Payments.Api itself on a timeout, while the antifraud service answered 503 only 34 times.
- **The 50 ms budget was chosen from a measurement of the antifraud service with a processor to itself** ([the second measurement](#stage-4-antifraud-second-measurement-on-linux): p99 6 ms at 600 per second). In the cluster all pods share the laptop's processor. The same check from inside its own pod answers with a median of 5 ms and a p99 of 8–12 ms without load, and with a median of 16–18 ms and a p99 of 94–241 ms under load.
- **Every cut-off costs a connection, and this makes for more cut-offs.** Over HTTP/1.1 a connection with an interrupted request is not reused. 2.83 connections per second to the antifraud service were being closed, and 0.057 to the bank. A request waited for a new connection for 20 ms at the median and 135 ms at p99, although DNS and a TCP connection between pods cost 1–3 ms: the rest is waiting for the processor.
- **The denials of the velocity rule became visible only after the fix:** 2.9 per second, 6% of the checks. Merchant 1 gets 10% of the k6 payments, about 300 per minute, and the rule allows 100 per minute for an ordinary merchant. Before the fix a check did not get as far as a decision.
- **The platform itself is still slow:** a median of 221 ms and a p99 of 1.9 s at 50 payments per second. The laptop's processor is not enough for the whole cluster; this is a separate task ([backlog.md](backlog.md), item 9).

## Cluster and method

| | |
|---|---|
| Cluster | k3d on the same laptop: 1 server + 2 agents; PostgreSQL in the cluster (CloudNativePG, synchronous replication) |
| Payments.Api | 2 replicas, HPA up to 4. At 50 payments per second it added pods in every run, and they started in the middle of the load |
| Antifraud | 2 pods, one uvicorn process each |
| Load | the SagaDrill preflight: [load/payments.js](../load/payments.js) through Traefik, 50 payments per second, the ordinary mix of merchants: out of 10,000, merchant 1 has about 10% of the payments |
| Before | six runs of 60 s, 22 Nov from 02:44 to 03:41, commit `ae542b8`: 50 ms per attempt, one retry, 150 ms for everything; the antifraud service's CPU request 100m |
| After | one run of 150 s, 22 Nov at 03:55, commit `04ff807`: 150 ms per attempt, 400 ms for everything; request 250m |

The antifraud service's decisions are the `rate` of the metric `payments.antifraud.decisions` over the last minute of the load. The attempt time is `http.client.request.duration` with `server.address="antifraud"`, the wait for a connection is `http.client.request.time_in_queue`, and closed connections are the counter of `http.client.connection.duration`. All of these are .NET metrics that Payments.Api already exposes.

## Results

| | Before: six runs | After |
|---|---|---|
| No decision in the request | 30–92%, median 51% | **0.1%** |
| Fail open, share of the checks | 15–45% | **0** |
| Antifraud denials | 0–0.6 per second | 2.9 per second |
| Attempt to the antifraud service, p50 | 23–54 ms | **13 ms** |
| Attempt to the antifraud service, p99 | 155–248 ms | **72 ms** |
| k6, median | 213–353 ms | 221 ms |
| k6, p95 | 0.71–1.47 s | 0.78 s |
| k6, p99 | 1.14–2.52 s | 1.87 s |
| Dropped iterations | 0–1.3% | 0.5% |

After the fix, 0.07 checks per second are left without a decision. Such payments wait in `authorized`, and recovery captures them.

### Where the time was lost

Measurements before the fix, during the warm-ups:

| What | Without load | Under load |
|---|---|---|
| A check from inside the antifraud pod, 200 in a row to `localhost`: p50 / p90 / p99 | 4.6–4.8 / 5.7–5.9 / 8–12 ms | 15.6–18.1 / 39.8–55.8 / 94–241 ms, 503: 4 and 16 of 200 |
| Waiting for a connection in Payments.Api: p50 / p99 | — | 20 / 135 ms |
| Connections closed per second, average over 5 minutes including pauses | — | antifraud 2.83, bank 0.057 |
| The Payments.Api thread pool: queue / threads, maximum over 20 minutes | — | 0–5 / 15 in the old pods, 24–29 in those added by HPA |

The network itself is cheap: a DNS query for the name `antifraud` from a pod has a p50 of 1.0 ms and a p99 of 1.9 ms, and DNS with a TCP connection to a neighboring pod 1.2 and 3.0 ms. This is one measurement, and it was not recorded whether there was load at that moment.

The processor at 50 payments per second (`kubectl top`, snapshots during two warm-ups before the fix): the k3d nodes together took 4.2 of 8 logical cores; the PostgreSQL primary 0.68 of a core, Payments.Api 0.76 for two pods, Kafka 0.72, Redis 0.33, the PostgreSQL replicas 0.24, the antifraud service 0.17 on one pod.

## What follows from this

- **The budget of a call is taken from a measurement in the place where the call runs.** 50 ms is right for an antifraud service that has its own processor. In a cluster where everyone shares four cores, the same budget turned a working service into an unresponsive one. So the cluster's budget is set in `deploy/k8s/payments-api.yaml`, while `appsettings.json` keeps 50/150 ms for local runs and the matrix.
- **A timeout over HTTP/1.1 costs twice:** both the attempt and the connection are cut off. With a narrow budget the cut-offs feed themselves: a new connection eats part of the next budget. HTTP/2 does not have this cost, since a stream is canceled rather than a connection, but uvicorn does not support it.
- **The thread pool was not starving.** The queue is around zero, and there are few threads. By all signs Payments.Api was waiting not for threads but for the processor.
- **Every preparation of an experiment needs a check that the dependency responds.** The preflight checked that the metrics exist, not what is in them. The line "the antifraud service responds" closes this: with 30–92% without a decision it would not have passed.
- **The cost:** while the antifraud service is down, a payment waits up to 400 ms for the answer "unknown" instead of 150, until the breaker opens.

## Limitations of the measurement

- **"Before" is six runs of 60 seconds, "after" is one of 150 seconds.** The spread of "before" is large, from 30 to 92% without a decision: it depended on what else was using the laptop. In the 60-second runs HPA added pods in the middle of the load, and for part of the minute cold pods were working. In the 150-second run the checks look at the last minute, when the new pods have already warmed up.
- **Two changes at once:** the budget and the antifraud service's CPU request. Their separate contributions were not measured.
- **The first runs went with drive C: almost full.** A repeat with 19 GB free showed the same picture, 71% without a decision. So the disk is not the cause, but the first numbers were taken with it full.
- **`kubectl top` gives snapshots, not averages.** A browser and the Claude application were running on the same laptop.

## How to reproduce

```powershell
dotnet run --project load\SagaDrill -c Release -- --only preflight
# "Before": on commit ae542b8, where deploy/k8s/payments-api.yaml has no Antifraud__Resilience__* yet
```

The check from inside the antifraud pod runs during the preflight warm-up. Merchant 999999 was chosen on purpose: the velocity rule will deny about half of the checks, which does not affect the response time.
```powershell
$script = @'
import json, time, uuid, urllib.request, urllib.error, datetime
lat, codes = [], {}
for _ in range(200):
    body = json.dumps({"paymentId": str(uuid.uuid4()), "merchantId": 999999, "amount": 1000, "currency": "RUB",
                       "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()}).encode()
    req = urllib.request.Request("http://127.0.0.1:8000/v1/checks", data=body, headers={"Content-Type": "application/json"})
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            r.read(); code = r.status
    except urllib.error.HTTPError as e:
        code = e.code
    lat.append((time.perf_counter() - t) * 1000); codes[code] = codes.get(code, 0) + 1
lat.sort()
print(f"codes={codes} p50={lat[100]:.1f} ms p90={lat[180]:.1f} ms p99={lat[198]:.1f} ms max={lat[-1]:.1f} ms")
'@
$pod = kubectl -n highload get pods -l app.kubernetes.io/name=antifraud -o jsonpath='{.items[0].metadata.name}'
$script | kubectl -n highload exec -i $pod -- python -
```

Queries to Prometheus (`kubectl -n monitoring port-forward svc/monitoring-prometheus 9090:9090`), right after the warm-up:
```
sum by (http_response_status_code, error_type) (increase(http_client_request_duration_seconds_count{job="payments-api", server_address="antifraud"}[10m]))
histogram_quantile(0.5, sum by (le) (rate(http_client_request_time_in_queue_seconds_bucket{job="payments-api", server_address="antifraud"}[5m])))
sum by (server_address) (rate(http_client_connection_duration_seconds_count{job="payments-api"}[5m]))
max by (instance) (max_over_time(dotnet_thread_pool_thread_count{job="payments-api"}[20m]))
```

# Stage 4: saga drills in the Kubernetes cluster

What the saga does in the cluster when the antifraud service denies, when there is no antifraud at all, when there is no Redis and when Payments.Api is killed in the middle of a saga. One command does everything, [load/SagaDrill](../load/SagaDrill). The tool checks the cluster, applies the load, breaks and restores the cluster itself, and writes `load/reports/saga-drill-<time>/report.md` with a list of checks.

## In short

- **All four phases passed all checks.** Every antifraud denial ended with the authorization being canceled. Only payments below ₽500 passed without a check. Not a single payment was left in progress, only captured ones got into the journal, and the money added up.
- **Payments were accepted without Redis.** All three Redis instances were stopped for 120 s. The Payments.Api limiter switched to the pod's local limit: 5,476 payments were created in that time out of about 5,495, and k6 had 0 errors. Without Redis the antifraud service answered 503, and the saga behaved as with the antifraud service down: small payments passed without a check, and not a single large one was captured before Redis came back ([below](#phase-redis-is-down)).
- **A killed Payments.Api left not a single unfinished saga.** The antifraud service denied every payment, and in the middle of the load all 4 Payments.Api pods were killed without a grace period. Captured payments of ₽500 and more: 0. Recovery took 261 abandoned payments to cancellation. In the bank emulator all 200 randomly chosen canceled payments are canceled too ([below](#phase-every-payment-is-denied-paymentsapi-is-killed)).
- **Both alerts fired 332 s after the antifraud service was stopped.** `PaymentsStuckInAuthorized` fires when the oldest waiting payment is at least 330 s old: the threshold is 300 s and `for` is 30 s. The age is counted from the creation of the payment, not from the stop ([an example where it fired sooner](#recovery-after-the-antifraud-service-comes-back)). The antifraud service was brought back after 450 s. `PaymentsStuckInCreated` stayed silent, as it should: the bank was responding.
- **Recovery worked through the queue slowly while the load was on. Fixed.** One check without a decision paused the whole pass for 10 s. Under load there are always such checks, and after the antifraud service came back recovery made 2–9 decisions per second, while `PaymentsStuckInAuthorized` stayed on for another 212–338 s. Now only an open circuit breaker of the antifraud service stops the pass: under the same load it is 58–91 decisions per second, and the alert goes out after 120–121 s ([below](#recovery-after-the-antifraud-service-comes-back)).
- **The client hardly noticed the antifraud failure.** Over 750 s of load k6 had 0 errors, a median of 172 ms and a p99 of 728 ms.
- **One preflight before the drills failed: 89.9% of the checks without a decision.** The commit was the same one that had given 0.5% an hour earlier. The antifraud service's 503 responses opened the circuit breaker in Payments.Api, and the platform did not get out of this state until the end of the load. After the antifraud service's Redis timeout in the cluster was raised from 20 to 40 ms, the share of 503 in the first minute of the warm-up became 0–15% instead of 22–38%. The first preflight after that rollout still failed, with 6.7% of the checks without a decision in the last minute; the next two passed with 0.0%.

## Cluster and method

| | |
|---|---|
| Cluster | the same k3d on the laptop: 1 server + 2 agents, PostgreSQL in the cluster, Payments.Api with 2–4 replicas (HPA), the antifraud service with 2 pods |
| Load | [load/payments.js](../load/payments.js) through Traefik, 50 payments per second, the ordinary mix of merchants: merchant 1 has about 10% of the payments |
| Preflight check | before every phase: the cluster, the `highload.saga` rules, a warm-up of 150 s, the antifraud service responds (less than 5% of the checks without a decision over the last minute of the warm-up) |
| Phase "denials" | 180 s of load; 22 Nov at 04:39, commit `84f6faa` |
| Phase "the antifraud service is down" | 60 s of load, 450 s without the antifraud service, another 240 s after it came back; 22 Nov at 06:50, commit `2732580` |
| Repeats of the phase "the antifraud service is down" | before the recovery fix: 22 Nov at 23:58, commit `7af25c0`, cluster at `1c86302`; after it: 23 Nov at 00:36 and 00:58, cluster at `490948a` (the Payments.Api image `18dda25`) |
| Phase "Redis is down" | 60 s of load, 120 s without Redis, another 240 s after it came back; 24 Nov at 01:01, commit `360b06a` |
| Phase "every payment is denied, Payments.Api is killed" | 180 s of load, the pods killed at second 90; 24 Nov at 01:12, commit `360b06a` |

- **A phase starts and ends in an idle cluster.** Before it there must be no payments in progress, and the outbox must be empty. A warm-up payment completed during the phase would get into its metrics but not into its payments.
- **The metrics are the difference of the saga counters before and after the phase, for each series.** This is not `increase()`, which extrapolates the values to the edges of the window. The payments of a phase come from the database, by `created_at`, with times by the database clock.
- **How the antifraud service is stopped.** `kubectl scale deployment/antifraud --replicas=0`, with the Argo CD auto-sync turned off for that time: otherwise selfHeal would bring the replicas back within seconds. After the phase the tool restores the auto-sync as it found it. On Ctrl+C or a failure it first restores the cluster.
- **The alert times come from the `ALERTS` samples.** An alert is considered cleared at the rule evaluation after its last firing sample.

## Phase "denials"

Merchant 1 gets about 300 payments per minute, and the velocity rule allows an ordinary merchant 100. The antifraud service denies the extra payments, and the saga cancels their authorization.

| | |
|---|---|
| k6 | 9,001 requests, 0 errors, median 189 ms, p99 408 ms |
| Payments of the phase in the database | `captured` — 8,311, `voided` — 513, `declined` — 177 |
| Antifraud decisions | allowed 8,302, denied 513, no decision 19 |
| Cancellations | a void after a denial: 513, and all the canceled ones belong to merchant 1 |
| Without a check (fail open) | 9 |

Checks of the phase:
- **Denials.** 513 denials, 513 cancellations.
- **Captured.** Captured 8,311 = allowed 8,302 + without a check 9.
- **The journal.** The journal has 44,759 payments, and Payments.Api also has 44,759 captured: a canceled payment has no outbox row. The balance of merchant 1 equals the sum of its captured payments minus the fee.

## Phase "the antifraud service is down"

The time is counted from the moment the antifraud service was stopped.

| Event | Time |
|---|---|
| The load started | −63 s |
| The antifraud service was stopped | 0 s |
| The antifraud service was brought back | +450 s |
| The antifraud replicas are ready | +480 s |
| The load ended | +690 s |

| Alert | Pending | Firing | Cleared |
|---|---|---|---|
| `PaymentsStuckInAuthorized` | +302 s | +332 s | +662 s |
| `AntifraudFailingOpen` | +32 s | +332 s | +602 s |
| `PaymentsStuckInCreated` | — | — | — |

| | |
|---|---|
| k6 | 37,465 requests, 0 errors, median 172 ms, p99 728 ms |
| Payments of the phase in the database | `captured` — 35,589, `voided` — 1,108, `declined` — 768 |
| Antifraud decisions | allowed 24,168, denied 1,108; no decision: 23,160 in the request, 148 in recovery |
| Without a check (fail open) | 11,421 |
| Waited for the antifraud service in `authorized` | 11,739 |
| Payments of ₽500 and more created while the antifraud service was down | 11,147: captured after it came back 10,605, canceled 319, declined by the bank 223, captured before it came back 0 |
| The longest wait in `authorized` | 510 s, until +524 s |
| All payments completed | 24 s after the load |

Checks of the phase:
- **Captured.** Captured 35,589 = allowed 24,168 + without a check 11,421.
- **Cancellations.** `payments.voided` is 1,108, and the database also has 1,108.
- **The journal.** 114,401 = 114,401.
- **The Ledger invariants** hold.
- **The cluster was restored to its previous state.** Two antifraud replicas are ready, and Argo CD is synchronized and reverts manual changes by itself again.

Payments of ₽500 and more are counted from +10 s after the stop: before that the antifraud pods were still terminating and could answer. 319 payments were canceled after the antifraud service came back. The velocity rule counts a payment in the minute of its creation, and during the failure merchant 1 accumulated more than 100 payments per minute.

### Recovery after the antifraud service comes back

In the first run the oldest payment waited until +524 s, 44 s longer than it took the antifraud replicas to become ready, and `PaymentsStuckInAuthorized` cleared only 212 s after the return. The guess was this. If in a pass the antifraud service gave no decision on even one payment, recovery ([`PaymentRecovery`](../src/Payments.Api/Recovery/PaymentRecovery.cs)) skipped the rest of the batch and waited 10 s. And under load checks without a decision happen with a working antifraud too.

By the time of the check no logs or Prometheus history were left for that run, so the drill report got a section "Как восстановление разобрало очередь" (How recovery worked through the queue). It is a series with a step of 15 s from the return of the antifraud service: recovery decisions per second, checks without a decision, the oldest payment in `authorized`, the antifraud service's response time. A repeat of the phase on 22 Nov at 23:58 confirmed the guess. After that, only an open circuit breaker of the antifraud service stops a pass: it already decides whether the antifraud service is down, by half of 20 or more calls failing within 10 s. One check without a decision now delays only its own payment. The repeats of 23 Nov at 00:36 and 00:58 are with this fix:

| After the antifraud service came back (+450 s) | Before the fix | After, 00:36 | After, 00:58 |
|---|---|---|---|
| Recovery decisions per second while the load is on | 12–88 from +510 to +555 s, then from +585 s to the end of the load 2–9 | 72–91 from +525 to +630 s | 58–77 from +494 to +644 s |
| Recovery checks without a decision | about 48, up to 0.5 per second | about 43, up to 0.6 per second | about 147, up to 1.7 per second |
| No payments in `authorized` older than a minute | +765 s, after the load, then 101–119 decisions per second | +645 s, the load was still on (until +689 s) | +659 s, the load was still on (until +689 s) |
| `PaymentsStuckInAuthorized` cleared | after 338 s | after 121 s | after 120 s |
| All payments completed | 68 s after the load | after 1 s | at once |

At 00:58 there were three times as many checks without a decision, up to 1.7 per second, and the pace still held at about 60 decisions per second: they no longer cause dips. For the first 30–60 s after the return there are almost no decisions in any run: the antifraud replicas are ready only after 14–31 s, and until the first successful trial calls the breaker is open and the pass pauses.

**An alert before 330 s.** In a run after the fix `PaymentsStuckInAuthorized` went to firing 301 s after the antifraud service was stopped, while the drill's check assumed that it could not fire before 330 s. The oldest of the payments that outlived the failure was created about 32 s before the stop: by the gauge it had been waiting for 497 s at +465 s. Most likely it was left without a decision in the request, and recovery picks a payment up only after 30 s, by which time the antifraud service was already gone. Its age raised the alert earlier. Now the check counts the early bound from the creation of such a payment and fails only if it was created earlier than `StaleAfter` + `Interval` (40 s) before the stop: recovery would have had time to check such a payment with a live antifraud.

## Phase "Redis is down"

The cluster has one Redis, three instances with Sentinel in a StatefulSet, and it serves both the antifraud service and the merchant limiter in Payments.Api. The tool scales the StatefulSet to 0 (`kubectl scale statefulset/redis --replicas=0`), with the Argo CD auto-sync turned off for that time. The time is counted from the stop.

| Event | Time |
|---|---|
| The load started | −63 s |
| Redis was stopped | 0 s |
| Redis was brought back | +120 s |
| All three instances are ready | +170 s |
| The load ended | +360 s |

| | |
|---|---|
| k6 | 20,982 requests, 0 errors, median 187 ms, p99 818 ms |
| Payments of the phase in the database | `captured` — 19,662, `voided` — 877, `declined` — 443 |
| Created while there was no Redis (from +10 s) | 5,476 of about 5,495 that k6 sent in that time |
| Antifraud decisions | allowed 15,635, denied 877; no decision: 8,144 in the request, 91 in recovery |
| Without a check (fail open) | 4,027 |
| Waited for the antifraud service in `authorized` | 4,117 |
| Payments of ₽500 and more created without Redis | 2,733: captured after it came back 2,591, canceled 72, declined by the bank 70, captured before it came back 0 |
| All payments completed | 1 s after the load |

Checks of the phase:
- **The limiter.** At least 90% of the payments k6 sent while there was no Redis were created: the limiter did not reject payments but switched to the local limit (`RedisCircuitBreaker`, stage 3).
- **Fail open.** 4,027 small payments were captured without a check. Not a single large one was captured before Redis came back.
- **Captured.** Captured 19,662 = allowed 15,635 + without a check 4,027.
- **Cancellations.** `payments.voided` is 877, and the database also has 877.
- **The journal.** 310,876 = 310,876.
- **The Ledger invariants** hold.
- **The cluster was restored to its previous state.** Redis is ready 3 out of 3 within 50 s of coming back, and Argo CD is synchronized and reverts manual changes by itself again.

A Redis instance counts as ready when Redis and its Sentinel answer PING. This says nothing about the master: until the Sentinels have agreed on it, the antifraud service may answer 503. How long this lasted in the run was not measured.

## Phase "every payment is denied, Payments.Api is killed"

Two items of the plan in one load. The antifraud service is given `ANTIFRAUD_VELOCITY_LIMIT=0` (`kubectl set env`, with the Argo CD auto-sync turned off for that time), and it denies every payment. The saga must cancel every payment the bank has approved. In the middle of the load all Payments.Api pods are killed at once: `kubectl delete pod --grace-period=0 --force`. The sagas they were running break off at any step: before the bank, between the approval and the cancellation, before the status is written. The abandoned payments are picked up by recovery, 30 s after their creation. The counters of the killed pods are lost with them, so this phase judges by the database and the bank, not by the metrics. The time is counted from the kill.

| Event | Time |
|---|---|
| The load started | −94 s |
| All 4 Payments.Api pods were killed | 0 s |
| The new pods are ready | +12 s |
| The load ended | +87 s |

| | |
|---|---|
| k6 | 8,980 requests, 424 errors, median 252 ms, p99 1,518 ms; the errors are requests cut off by the kill and Traefik's responses while there were no new pods |
| Payments of the phase in the database | `voided` — 8,031, `declined` — 273, `captured` — 252 |
| Captured | of ₽500 and more: 0; smaller ones without a check: 252 |
| Canceled | 8,031, of which by recovery (30 s or more after creation): 261 |
| The bank on 200 random canceled payments | `voided` — 200 |
| All payments completed | 1 s after the load |

Checks of the phase:
- **Payments.Api was killed and came back up.** The new pods are ready after 12 s.
- **The antifraud service denied everything.** There are no captured payments of ₽500 and more; 8,031 were canceled.
- **The bank confirms the cancellations.** Of 200 random canceled payments of the phase, all 200 are `voided` in the bank emulator.
- **Recovery took the abandoned payments to cancellation.** 261 payments.
- **The journal.** 318,080 = 318,080: the canceled payments did not get into the journal.
- **The Ledger invariants** hold.
- **The cluster was restored to its previous state.** The antifraud service has no `ANTIFRAUD_VELOCITY_LIMIT`, and Argo CD is synchronized and reverts manual changes by itself again.

**252 small payments were captured without a check although the antifraud service denied everything.** This means the saga got no answer from the antifraud service on them and went by fail open. The criterion is not violated: this is how it should be when the antifraud service is unavailable. Payments by 10 s, UTC:

| Created | 22:16:20 | 22:17:30 | 22:17:40 | 22:17:50 | 22:18:00 | 22:18:10 | 22:18:20 | The other 10-second intervals |
|---|---|---|---|---|---|---|---|---|
| `captured` | 7 | 23 | 1 | 117 | 70 | 23 | 1 | 0 |

The table has 242 payments. The other 10 were created in the 22:17:20 interval, when the pods were killed. It has fewer than 200 canceled payments, and the query by intervals did not show it. Almost all payments without a check were created in the first 50 s after the kill, and most of them 30–50 s after it. In time this coincides with recovery picking up the abandoned sagas (30 s after their creation) and adding checks to the antifraud service all at once, on top of the load on new, cold pods. The 7 payments at 22:16:20, at second 30 of the load, coincide with a spike of virtual users in k6. Which breaker opened and why was not checked against the metrics.

## The preflight failure and the Redis timeout

The preflight at 05:42 (commit `84f6faa`) showed 89.9% of the checks without a decision. Before that, on the same commit, it was 0.1% (03:55) and 0.5% (04:39). The load was the same, about 50 requests per second, but the whole platform had become slower:

| The last minute of the warm-up | 04:39 | 05:42 |
|---|---|---|
| k6 median | 215 ms | 502 ms |
| p99 k6 | 1,234 ms | 3,939 ms |
| Attempt to the antifraud service, p50 / p99 | 10 / 71 ms | 67 / 353 ms |
| Left waiting for the bank | 0 | 2.3 per second |
| The WSL VM busy, out of 8 logical cores, without iowait | 4.8 | 6.8 |
| Exceptions per second in a Payments.Api pod | 0.0–0.2 | 46–65 |

**What sustained the failure.** In the last minute there were 2,634 checks. Only 296 requests went to the antifraud service, and about 2,500 checks ended without a single request. The client's circuit breaker opened 44 times in that minute across four pods and closed 9 times, so it was open for about 90% of the time. There is one trial attempt after 5 s, and while the processor was busy it failed more often than it passed.

**What opened it.** The antifraud service's 503 responses. By the uvicorn log, in the first minute of the load the antifraud service answered 503 to 22% of the requests at 04:39 and to 38% at 05:42. Together with the attempts that ended on a timeout, this is what went over 50% of failures, after which the breaker opens. In the last minute the antifraud service was getting about 5 requests per second and still answered 503 to 59% of them. Its 8 slots cannot be filled at such a load ([admission.py](../src/antifraud-service/antifraud/admission.py)), so Redis did not respond within 20 ms.

**What was not confirmed:**
- **A slow Sentinel.** Sentinel has exactly as many connections as the readiness probes make, one every 5 seconds. There were no reconnections to Sentinel, which a long search for the master would have caused. But the investigation did find a defect for the future. Since version 6 redis-py repeats a call on a timeout 10 times with a pause of up to 1 s if the client has no retry policy of its own, and the Sentinel clients in the antifraud service were created exactly this way. A check for which all three Sentinels are silent answered 503 after 29 s instead of 1.5 s and held a slot in `admission.py`. Now the Redis and Sentinel clients have no retries, and the test with silent Sentinels ([test_redis_client.py](../src/antifraud-service/tests/test_redis_client.py)) passes in 1.5 s with the fix and fails at 29.8 s without it.
- **A slow Redis by itself.** The rate limiter in Payments.Api did not get a response from Redis within 100 ms in those same minutes either, but at the same time 3–14 tasks were waiting in its thread pool. Payments.Api itself was short of processor too.

**What was fixed.** The 20 ms of `ANTIFRAUD_REDIS_TIMEOUT_MS` were calculated for an attempt of 50 ms, while in the cluster an attempt has lasted 150 ms since the previous section. A check makes up to three Redis calls, so in the cluster the timeout is set to 40 ms: 3 × 40 = 120 ms, which is less than an attempt ([deploy/k8s/antifraud.yaml](../deploy/k8s/antifraud.yaml)).

Three preflights after this, 22 Nov from 06:41 to 06:49, commit `2732580`:

| Run | 503 from the antifraud service in the first minutes | No decision in the last minute | k6 median / p99 |
|---|---|---|---|
| 06:41, the first after the rollout | 15%, then 12% | 6.7%, the preflight did not pass | 255 / 2,441 ms |
| 06:43 | about 5% | 0.0% | 193 / 1,529 ms |
| 06:46 | 0% | 0.0% | 193 / 363 ms |

## What follows from this

- **The saga alerts were tested by a real failure, not only by promtool tests.** Both fired 332 s after the stop, 2 s later than the earliest possible moment for a payment created at the moment of the stop. Only a lower threshold or a more frequent evaluation of the rules would make them faster.
- **Fail open and waiting in `authorized` work as intended.** While there is no antifraud, small payments pass and large ones wait, and after the antifraud service comes back not a single large one is captured without its decision.
- **The budget of every call in the cluster has to be calculated from the budget of the attempt.** The budget of an attempt to the antifraud service was corrected in the previous section, while the Redis timeout inside the antifraud service was still sized for the old 50 ms. A narrow nested budget on an overloaded laptop turns a working Redis into an unavailable one.
- **The failure is sustained by the breaker, not by the cause.** The circuit breaker does what it is for: it does not send requests to a failing service. On an overloaded platform the cost of this is minutes in which 97% of the checks are left without a decision although the antifraud service could have answered.
- **A Redis failure does not stop payment intake.** The limiter switches to the local limit, an antifraud service without Redis is the same as an antifraud service that is down, and the saga copes with it. The Redis instances are ready 50 s after coming back, and large payments can wait all that time.
- **Killing Payments.Api at any step of the saga is safe.** Recovery finishes an abandoned payment, and an authorization approved by the bank is canceled rather than left hanging. The cost of the kill is 424 errors for the client.
- **Pause because of a dependency by its breaker, not by one failure.** Recovery and requests call the antifraud service at the same time, and under load single failures are inevitable. Pausing on each of them worked through the queue ten times more slowly than it could have been.
- **A cold start remains the weak spot.** While HPA brings the pods from 2 to 4, there are 12–15% failures even with 40 ms. This is the laptop's processor, [item 9](backlog.md).

## Limitations of the measurement

- **Each phase was run once.** The phase "the antifraud service is down" was run three more times: once before the recovery fix and twice after it.
- **The Payments.Api pods were killed once, at a random moment.** At 50 payments per second, breaking off exactly between the bank's approval and the cancellation is a matter of chance. What was checked is that every abandoned payment ended in a cancellation, whatever step it stopped at. How many sagas stopped at each step was not measured.
- **The bank was asked about a sample.** 200 random canceled payments out of 8,031, one request each through a port-forward.
- **The timeout was checked on three runs before and three after.** The failure with 20 ms happened in one run out of three, so the main measure is the share of 503 in the first minute, not whether the preflight passed.
- **Much else changed together with the timeout:**
  - new images from Dependabot updates: FastAPI 0.162.5 → 0.163.0 in the antifraud service, StackExchange.Redis 3.4.31 → 3.4.35 in Payments.Api;
  - the collection of API server metrics was turned off, so Prometheus has less work ([lesson 12](observability.md#what-the-monitoring-taught-us));
  - the pods were restarted.

  The separate contributions of these changes were not measured.
- **The failure at 05:42 was analyzed from one run.** The Prometheus history for the 04:39 run was gone within two hours (the same lesson 12), so the first minutes of both runs were compared by the antifraud log.
- **The antifraud service has no metrics of its own.** In the uvicorn log the 503 responses "overloaded" and "redis unavailable" cannot be told apart. The conclusion that the 503s came from Redis was drawn from the load of 5 requests per second.

## How to reproduce

```powershell
dotnet run --project load\SagaDrill -c Release                    # all phases, about 35 minutes
dotnet run --project load\SagaDrill -c Release -- --only deny      # the preflight and "denials"
dotnet run --project load\SagaDrill -c Release -- --only outage    # the preflight and "the antifraud service is down", about 18 minutes
dotnet run --project load\SagaDrill -c Release -- --only redis     # the preflight and "Redis is down", about 11 minutes
dotnet run --project load\SagaDrill -c Release -- --only kill      # the preflight and "every payment is denied, Payments.Api is killed", about 10 minutes
```

Payments of the phase "Payments.Api is killed" by 10 s, canceled and captured, UTC:
```powershell
$pg = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $pg -c postgres -- psql -d payments -c "select to_char(date_bin('10 seconds', created_at, timestamptz '2000-01-01'), 'HH24:MI:SS') t, count(*) filter (where status = 'voided') voided, count(*) filter (where status = 'captured') captured from payments where created_at > now() - interval '3 hours' group by 1 having count(*) filter (where status = 'voided') > 200 order by 1"
```

The share of 503 from the antifraud service by minute, local time, right after the run:
```powershell
kubectl -n highload logs -l app.kubernetes.io/name=antifraud --since=30m --timestamps --tail=-1 --prefix |
  Select-String '"POST /v1/checks HTTP/1.1" (\d{3})' |
  ForEach-Object { [pscustomobject]@{ Minute = ([datetime](($_.Line -split ' ')[1].Substring(0, 19) + 'Z')).ToString('HH:mm'); Status = $_.Matches[0].Groups[1].Value } } |
  Group-Object Minute | Sort-Object Name | ForEach-Object {
    $bad = @($_.Group | Where-Object Status -eq '503').Count
    '{0}  requests {1,5}  503: {2,5} ({3:N0} %)' -f $_.Name, $_.Count, $bad, (100 * $bad / $_.Count)
  }
```

Attempts to the antifraud service and circuit breaker events over the last minute, in Prometheus:
```
sum by (http_response_status_code, error_type) (increase(http_client_request_duration_seconds_count{job="payments-api", server_address="antifraud"}[1m]))
sum by (pipeline_name, strategy_name, event_name) (increase(resilience_polly_strategy_events_total{job="payments-api"}[1m]))
```

# Stage 4: the matrix with the antifraud service

The item of the stage 4 plan (task 7): "Run 3 of the matrix with `--antifraud` and without: the other merchants have no cancellations, p99 is within the stage 3 thresholds, the HOT share is measured". The matrix got the `--antifraud` flag, but it never came to the series: trial runs showed that on the laptop run 3 with the antifraud service does not fit into the processor. The criterion is not met, and the cause is the laptop, not the saga.

## In short

- **Without the antifraud service, run 3 is clean: p99 of the other merchants is 94–115 ms, there are no 202s, the thresholds are met.** This is the baseline on the same commit.
- **With the antifraud service there was no steady state in any of the five trial runs.** The antifraud service's circuit breaker opened 3–6 times in 40 seconds, and each time, having closed, it opened again at once. From 36 to 49% of the payments passed without a check (fail open), and as many waited for recovery in `authorized`.
- **Even without the antifraud service the platform takes about 7 of the 8 logical cores.** In these conditions the antifraud service responds slowly or with 503. As soon as checks go to the service, the Payments.Api thread pool builds up a queue (up to 527 tasks), attempts are cut off, the breaker opens, fail open frees the processor, and it all repeats.
- **The other merchants had no cancellations in any run;** the hot one had 2989–3482 per run: the velocity rule with a limit of 300 per minute works as intended.
- **With 1–2 antifraud processes the matrix thresholds are "met", but this is not a pass:** almost half of the payments went without a check, and the antifraud service's processor use was 0.00–0.01 of a core. Fail open is cheap, which is why p99 is good.

## Test setup and method

| | |
|---|---|
| Laptop | the same: i5-8250U, 4 cores / 8 threads, 24 GB, Windows 11; k3d stopped |
| Antifraud | `--antifraud`: an image from the [Dockerfile](../src/antifraud-service/Dockerfile), a Linux container in the docker compose network next to Redis, Redis database 1, port 127.0.0.1:5400; 1, 2 or 4 uvicorn processes (`--antifraud-workers`); the velocity rule is 300 per minute for a merchant without a quota (`--antifraud-velocity`, as in the plan) |
| Payments.Api | on Windows, as always in the matrix; it reaches the antifraud service through the Docker Desktop port forwarding. The antifraud budget is 50/150 ms from `appsettings.json` in the first run and 150/400 ms after that, as in the k3d cluster |
| Load | run 3: 1000 payments per second, 90% to the hot merchant; the limiter lets about 210 per second through for it, and the other 49 merchants get about 100; about 310 checks per second |
| Runs | one repeat of 30 s each, a warm-up of 10 s; the reports are `load/reports/matrix-20261123-*` |

Before every repeat the matrix clears Redis database 1, and after the load it waits until the recovery queue is empty and only then counts the payment totals. Checks without a decision, fail open, breaker openings and recovery pauses are counted from the Payments.Api logs; the antifraud service's processor use is the median of `docker stats` over the load.

## Results

23 Nov, commit `b873e0d`; the first run was on `988e1e0` with an uncommitted version of the flag.

| Time | Antifraud | Budget, ms | p99 other, ms | 202 for other | Fail open | Through recovery | No decision, /s | Breaker openings | Antifraud, cores | Not sent by k6 | Thresholds |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 13:29 | 4 processes | 50 / 150 | 1042 | 48% | 47% | 47% | 13.3 | 6 | 0.02 | 1046 | violated |
| 13:46 | 4 processes | 150 / 400 | 1466 | 42% | 43% | 43% | 28.6 | 4 | 0.27 | 2010 | violated |
| 13:51 | Fake | — | 94 | 0% | — | 0% | — | — | — | 0 | ok |
| 13:56 | 4 processes | 150 / 400 | 2229 | 35% | 36% | 36% | 60.6 | 3 | 2.03 | 5631 | violated |
| 13:58 | Fake | — | 115 | 0% | — | 0% | — | — | — | 0 | ok |
| 14:00 | 1 process | 150 / 400 | 202 | 48% | 49% | 48% | 1.2 | 6 | 0.00 | 7 | ok, but see above |
| 14:02 | 2 processes | 150 / 400 | 236 | 48% | 46% | 49% | 3.1 | 6 | 0.01 | 0 | ok, but see above |

**Processor use by process** during the load, in cores (8 logical), taken with `Get-Process` over 25 seconds of the runs at 13:56 and 13:58. The measurement window did not coincide with the load exactly, so the totals are a guideline.

| Process | With the antifraud service, 4 processes | Without it |
|---|---|---|
| Payments.Api | 2.39 | 1.91 |
| vmmemWSL (Kafka, Redis, antifraud) | 2.10 | 1.83 |
| postgres | 0.88 | 1.23 |
| k6 | 0.58 | 0.75 |
| com.docker.backend | 0.25 | 0.36 |
| The rest of the top dozen | 1.13 | 0.80 |
| Total | about 7.3 | about 6.9 |

**How the breaker behaves** (the Payments.Api log, the run at 14:00 with one process). In the first second of the warm-up 352 attempts do not fit into the budget: everything is cold, and the breaker opens. After that, every 5 seconds it goes half-open, the trial call succeeds, the breaker closes, the whole flow hits the service at once, the antifraud service answers 503 to 22–61 requests in a row, and the breaker opens again. With four processes there are attempt timeouts instead of 503s, hundreds per second, and a Payments.Api thread pool queue of up to 527 tasks.

## What was checked along the way

- **The address.** Docker publishes the port only on 127.0.0.1, while `localhost` is `::1` first. Checked: Windows rejects `::1` at once (WSAEACCES, 2–4 ms), and a new connection by `localhost` costs 7 ms against 4–6 by 127.0.0.1. This is not the cause; the matrix goes to 127.0.0.1 anyway.
- **The path from Windows into the container.** k6 from Windows straight to the antifraud service, 300 per second, the test setup without load: with connection reuse p95 is 7.5 ms and p99 12.5 ms; with a new connection for every request p95 is 19.6 ms and p99 44 ms. Cutting off an attempt on a timeout closes the HTTP/1.1 connection, and the next one needs a new one. This is the same effect as in the k3d cluster ([`payments-api.yaml`](../deploy/k8s/payments-api.yaml)), so the matrix took the cluster's budget, 150/400 ms. It did not change the picture.
- **The number of antifraud processes.** 310 checks per second is less than one process sustains on a free core (about 550 per second). With one process there are almost no timeouts but there are 503s every time the breaker closes; the log of the run with two processes was not analyzed.

## What follows from this

- **Run 3 with the antifraud service cannot be measured on this laptop.** The platform is short of processor even without the antifraud service; the check adds about a core for the service itself plus the port forwarding, and the machine goes into breaker oscillations. This is the same limit as in item 9 for the k3d cluster.
- **The breaker or the limit on concurrent checks must not be tuned to the laptop:** that would hide the overload, not measure it.
- **The matrix code with `--antifraud` stays** for a measurement on a machine where the platform has a reserve: the flags `--antifraud`, `--antifraud-workers`, `--antifraud-velocity`, the payment totals after recovery, the cancellations of the others and of the hot merchant.

## Limitations of the measurement

- One repeat of 30 seconds each; the spread was not assessed.
- Processor use by process was taken once for each mode, by hand in a second window.
- The split of the antifraud service's 503s into "overloaded" and "redis unavailable" was not looked at: the antifraud service has no metrics of its own, and the uvicorn log does not tell them apart.

## How to reproduce

```powershell
k3d cluster stop highload
dotnet run --project load\Matrix -c Release -- --runs 3 --repeats 1 --duration 30 --warmup 10 --antifraud
dotnet run --project load\Matrix -c Release -- --runs 3 --repeats 1 --duration 30 --warmup 10 --antifraud --antifraud-workers 1
dotnet run --project load\Matrix -c Release -- --runs 3 --repeats 1 --duration 30 --warmup 10
```

Processor use by process, in a second window, once `Run 3a:` appears in the first:
```powershell
$a = Get-Process | Group-Object Name | ForEach-Object { [pscustomobject]@{ Name = $_.Name; Cpu = ($_.Group | Measure-Object CPU -Sum).Sum } }; Start-Sleep 25; $b = Get-Process | Group-Object Name | ForEach-Object { [pscustomobject]@{ Name = $_.Name; Cpu = ($_.Group | Measure-Object CPU -Sum).Sum } }; $b | ForEach-Object { $n = $_.Name; $was = ($a | Where-Object Name -eq $n).Cpu; [pscustomobject]@{ Name = $n; Cores = [math]::Round(($_.Cpu - $was) / 25, 2) } } | Sort-Object Cores -Descending | Select-Object -First 12 | Format-Table -AutoSize
```

The path from Windows into the antifraud container, without Payments.Api:
```powershell
$net = docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' payments-redis
docker run -d --name af-probe --network $net -p 127.0.0.1:5400:8000 -e ANTIFRAUD_REDIS_URL=redis://payments-redis:6379/1 -e ANTIFRAUD_VELOCITY_LIMIT=1000000 highload-antifraud:matrix uvicorn antifraud.main:app --host 0.0.0.0 --port 8000 --workers 4 --log-level warning
Start-Sleep 15; k6 run -e RATE=300 -e DURATION=30s load/antifraud.js; k6 run --no-connection-reuse -e RATE=300 -e DURATION=30s load/antifraud.js
docker rm -f af-probe
```

# HTTP and gRPC compared in the antifraud service

**Status as of 3 Dec 2026.** The [experiment plan](antifraud-grpc-plan.md) was drawn up after the implementation in `5b5a40b`. Three pairs were run. HTTP remains the default mode. The [direct k6 scenario](../load/antifraud.js) is started through AntifraudBench (HTTP by default, `--grpc` for gRPC). Matrix uses `--antifraud` and `--antifraud-grpc`.

On a dedicated test setup with Docker Desktop, k6 and the Compose infrastructure up, run the [paired series](../load/compare-antifraud.ps1) from the repository root. **The direct bench clears DB 2 of payments-redis; Matrix with --fresh recreates the test data.** Save the directories from load/reports. For a single series pass `-Series Direct` or `-Series Matrix`.

```powershell
./load/compare-antifraud.ps1
```

In the direct test `decision_ms` measures a successful call on the k6 side with millisecond precision. The gRPC connection is made before the measurement, while HTTP may include the first connection. Compare only new series. Check `attempts`, `check_failed`, `decisions` and `refusals` in the JSON. For Matrix, separately confirm the number of RPCs and the decisions on the request path by telemetry. The chosen mode alone does not prove this.

## Results of 3 Dec 2026

The base is `cc49d29` with uncommitted changes; the exact snapshot was not saved. Windows, Docker Desktop 29.9.3, k3d stopped, k6 2.2.0. The command above, in the order HTTP/gRPC, gRPC/HTTP, HTTP/gRPC. Four uvicorn processes without a CPU limit, a Redis timeout of 20 ms, the regular limit on checks. A direct test with 10,000 merchants, a warm-up of 15 s, a step of 60 s. Medians of three repeats, with the minimum and maximum in parentheses. Latencies are for successful decisions only.

| Checks/s | Transport | Decisions/s | p95, ms | p99, ms | CPU antifraud / Redis / k6, % of a core |
|---:|---|---:|---:|---:|---|
| 300 | HTTP | 300 (294–300) | 5 | 10 (7–81) | 67 / 11 / 36 |
| 300 | gRPC | 300 (300–300) | 4 | 6 (6–6) | 79 / 12 / 48 |
| 600 | HTTP | 600 (599–600) | 9 | 25.2 (24–34) | 173 / 23 / 79 |
| 600 | gRPC | 600 (600–600) | 7 | 16 (15–25) | 193 / 25 / 109 |
| 1000 | HTTP | 940 (903–965) | 44 | 67 (56–81) | 383 / 34 / 131 |
| 1000 | gRPC | 990 (937–995) | 82 | 142 (76–507) | 352 / 37 / 166 |

At 1000/s the target p99 ≤ 20 ms was not reached even once. The median of errors is 6.0% for HTTP and 0.1% for gRPC. In the third gRPC pair 57.2 iterations/s were dropped (5.72%). This repeat is kept in the descriptive statistics but does not qualify for the result. In the third HTTP repeat at 300/s the antifraud service's CPU rose from 67 to 137% and p99 to 81 ms. The cause of the outliers was not established.

### Matrix, run 3a

1000 payments/s, 90% to the hot merchant, the limiter on, a warm-up and a measurement of 60 s each. The budget is 150 ms per attempt and 400 ms in total. The start time of the AntifraudBench and Matrix directories is given by the laptop's clock in the HHMMSS format.

| Pair | Mode | Direct / Matrix | p99 other, ms | Fail open | Breaker openings | Dropped by k6 | Until the queue was empty, s |
|---|---|---|---:|---:|---:|---:|---:|
| 1 | HTTP | 180043 / 180423 | 2179 | 34.53% | 7 | 2850 | 113 |
| 1 | gRPC | 180920 / 181300 | 423 | 47.47% | 11 | 134 | 117 |
| 2 | gRPC | 181726 / 182102 | 415 | 46.65% | 12 | 0 | 129 |
| 2 | HTTP | 182539 / 182913 | 1991 | 34.06% | 6 | 3312 | 88 |
| 3 | HTTP | 183320 / 183658 | 967 | 44.82% | 11 | 1575 | 126 |
| 3 | gRPC | 184139 / 184519 | 431 | 47.78% | 12 | 300 | 137 |

All six invariant checks passed, and all six runs violated the k6 thresholds. The median p99 of the other merchants (`other`) fell from 1991 to 423 ms, but fail open rose from 34.53 to 47.47% of the created payments (+12.94 pp), and the median share of their requests answered with HTTP 202 rose from 35.9 to 48.4%. All HTTP runs dropped more than 1% of the 60,000 planned iterations. The actual flows differed.

In the Payments.Api logs for the full gRPC runs there are 2444, 2684 and 2272 `Call failed` messages with `DeadlineExceeded`, including the time outside the measurement. The antifraud service's CPU in the window was 0.02 of a core in all three cases. When the breaker is open, the saga can finish a request quickly without calling Python. A low p99 does not prove that the check became faster. Testing the hypothesis takes the actual RPCs by Python process, traces, and counters of the original and background decisions. Check how long-lived HTTP/2 connections are distributed and repeat with a CPU reserve. Until then we keep HTTP. On this profile both modes need more work.

## Comparison method

| Series | Load | What to compare |
|---|---|---|
| The antifraud service separately | k6 → antifraud → Redis. Steps of 300, 600 and 1000 checks/s | The number of allow and deny decisions per second, p95 and p99 of successful checks, the shares of errors and overload, the CPU of the antifraud service, Redis and k6. Check separately the stage 4 target of p99 ≤ 20 ms at 1000 checks/s |
| The payment as a whole | k6 → `POST /payments`, run 3 of the matrix with a hot merchant and the real antifraud | The share of timely decisions, p95 and p99 of payments for the hot and other groups, the CPU of Payments.Api and the antifraud service, timeouts, retries, breaker openings, fail open, HTTP 202, the recovery queue |

A timely decision is an `allow` or `deny` that the saga received during the original request. The denominator is all the saga's checks on the `request` path, including `unknown` with an open breaker. A payment with a retry is counted once. Decisions of background recovery are counted separately. A quick fail open can improve the p99 of payments while the share of checked payments falls.

- Compare on one commit in Release with 1% trace sampling, the Docker priority Normal and an open load model. Record the number of processes, the resources, the Redis parameters, the limit on concurrent checks, the timeouts, the retries, the merchant profile and the amounts. Use the same warm-up and duration for both modes.
- Alternate the order of HTTP and gRPC, with at least three repeats of each variant per step. Before every run reset the antifraud service's test data in a dedicated Redis database; for the matrix use `--fresh`. Reusing saved decisions between series would distort the cost of a check.
- If the share of dropped iterations is above 1%, exclude the run from the final median and show it separately. In the matrix count the expected 429s separately. After the load wait until recovery finishes, the outbox is empty and the Ledger lag is zero, and check `/invariants` → `ok: true`.
- Publish the date, the SHA, the characteristics of the test setup, the exact commands for both modes, the figures of every repeat and the medians within a series. If the CPU was not enough, say at which steps the comparison remained open.

# Stage 5: the cost of the final status event

The first task of stage 5 is an event for every final status of a payment, for the payment history and later for webhooks. The event is written to the outbox by the same command that changes the status, like `PaymentCaptured` for the journal. The question of the measurement: how much the extra outbox rows cost. The stage plan wrote down the rule in advance: if in runs 1 and 4 of the matrix the outbox age or p99 goes beyond the stage 3 thresholds, the fallback option replaces one topic for all outcomes.

## In short

- **One topic for all outcomes did not hold up.** Every captured payment got two outbox rows: `PaymentCaptured` for the journal and `PaymentFinalized` for the history. Under load the relay could not keep up with twice the number of rows: the outbox grew throughout the load, and the oldest row waited for up to a minute (the median of the maximums is 47 and 56 s against 2.4 and 2.9 s before the change, in a series under the same conditions).
- **The fallback option brought the outbox back to where it was.** `PaymentFinalized` is written only for `declined` and `voided`; a captured payment is still one `PaymentCaptured` row, and the history reads it too. The outbox age is 1.2 and 0.9 s against 0.8 s before the change, and the journal catches up within a second. This is how it was done.
- **The p99 of payment intake is within the spread of the repeats** but higher by the median: 582 and 783 ms against 546 and 629. The spread within each series is wider than the difference (477–596 and 466–989 ms in run 1), so a difference in the code is not proven; when the stage is repeated, check it with one more pair of series.
- **On the laptop the stage 3 thresholds for p99 and `dropped_iterations` do not pass even without the change,** 3 out of 3 in both series. That is why the outbox age decided: by this rule p99 does not distinguish "before" from "after".

## Test setup and method

| | |
|---|---|
| Matrix | `--runs 1,4 --repeats 3 --fresh`: 1000 and 1500 payments per second without a hot merchant, the limiter on, 120 s each, a warm-up of 60 s; `FakeAntifraud` allows everything |
| "Before" | commit `731e0f0`, a separate working copy (`git worktree`); 24 Nov at 20:56 |
| The fallback option | `ffa1c75` and the uncommitted change with the fallback option; 24 Nov at 21:11 |
| One topic | `ffa1c75`; 24 Nov at 02:30, right after its own "before" at 02:15 |
| Conditions | Both evening series were run with k3d stopped. For the night ones it is unknown whether k3d was running; so one topic is compared only with its own "before", taken right before it in the same conditions |

The report of the evening "before" series was lost together with the working copy: `git worktree remove` also deleted the ignored `load/reports`. Its numbers below are from the matrix output in the console, by repeat. The other reports are in `load/reports/matrix-20261124-021500`, `-023000` and `-211100`.

## One topic for all outcomes

| | Before | One topic |
|---|---|---|
| Outbox age, max, median of the repeats, run 1 / 4 | 2.4 / 2.9 s | 46.7 / 55.7 s |
| Caught up after the load | ≤ 1 s | 11 / 13 s |
| p99 of the other merchants, run 1 / 4 | 1278 / 1285 ms | 1470 / 1290 ms |
| Not sent, run 1 / 4 | 23 / 51% | 29 / 51% |
| `/invariants` | ok | ok |

At night the platform was twice as slow as in the evening (p99 1.3 s against 0.5–0.6), but both night series were taken one after the other in the same conditions. The outbox grew by ~800 rows per second throughout the load: about 750 payments per second went through, with twice as many outbox rows, and under load the relay could not drain them. After the load it worked through 90,000 rows in 11–17 s: by itself it is fast, but during the load the processor and Postgres are busy with payment intake.

## The fallback option

| Repeat | p99 other, ms: before / after | Not sent: before / after | Outbox, max, s: before / after | Caught up, s |
|---|---|---|---|---|
| 1a | 596 / 466 | 2.1 / 1.1% | 0.8 / 0.9 | ≤ 1 / ≤ 1 |
| 1b | 477 / 582 | 1.7 / 1.6% | 0.6 / 1.2 | ≤ 1 / ≤ 1 |
| 1c | 546 / 989 | 1.7 / 10% | 0.8 / 1.5 | ≤ 1 / ≤ 1 |
| 4a | 629 / 626 | 30 / 31% | 0.8 / 0.8 | ≤ 1 / ≤ 1 |
| 4b | 612 / 824 | 28 / 35% | 0.8 / 1.1 | ≤ 1 / ≤ 1 |
| 4c | 787 / 783 | 32 / 36% | 0.8 / 0.9 | ≤ 1 / ≤ 1 |
| **Median, run 1 / 4** | **546 / 629 → 582 / 783** | | **0.8 / 0.8 → 1.2 / 0.9** | |

`/invariants` is ok in all 12 repeats. HOT updates are 93–97% in both series.

In repeat 4c "after" k6 got 4,751 refused connections (`connectex: actively refused`, 4.1% of the requests), all in the first 27 seconds of the repeat and none after that. This is a refusal at the TCP level, before the application: Payments.Api was working at the time, and the outbox was moving. No connection with the change is visible, and the cause was not investigated; the other 11 repeats of the evening have no refused connections.

## What follows from this

- **Doubling the outbox is not free even with a fast relay.** The cost of an outbox row is not only the write to Postgres but also a place in the queue of the single relay, whose throughput under load is about 750 rows per second on this laptop. An event for every captured payment eats up the whole reserve.
- **The history and the webhooks read two topics.** `payments.captured` for captured payments, `payments.finalized` for declined and canceled ones; each payment has one event. This is the cost paid for the outbox, and it is written down in the contract (`src/Contracts/PaymentFinalized.cs`).
- **SQL builds the event from the written row,** for `PaymentCaptured` too: `createdAt` and the time of the final status in the event are the same as in the database, to the microsecond. Otherwise the history would differ from the PostgreSQL list at page boundaries.

## Limitations

- Three repeats per series; the difference in p99 is smaller than the spread of the repeats.
- The report of the evening "before" was restored from the console output: it has no `backlog.csv` and no k6 charts.
- The refused connections in 4c were not investigated.

## How to reproduce

```powershell
k3d cluster stop highload
git worktree add ..\Highload-before 731e0f0
cd ..\Highload-before
dotnet run --project load\Matrix -c Release -- --runs 1,4 --repeats 3 --fresh
# copy the report from ..\Highload-before\load\reports before removing the working copy
cd ..\Highload
git worktree remove ..\Highload-before
dotnet run --project load\Matrix -c Release -- --runs 1,4 --repeats 3 --fresh
```

## Diagnostics of telemetry and antifraud timeouts, 13 December 2026

One diagnostic run of the HTTP path was done in the k3d test cluster through `load/history-comparison.js`: 60 s, 25 POST/s, 10 history reads/s; the amount of every test payment is ₽100. Payments API `903b9785dd93`, antifraud `2cf7186b8763` and two antifraud replicas were used. The generator and the platform shared the laptop's resources. For every POST, generating a `traceparent` and recording the trace identifier were turned on; this is additional load, so this run is not an estimate of the performance limit. HPA raised the number of Payments API replicas from 2 to 4 during the run.

k6 completed 2,077 requests with successful HTTP checks and 25 dropped iterations; the criterion of no drops was violated. The p99 of POST by k6 is 3.37 s. A successful response to the creation does not by itself prove that a decision of the antifraud service was received: an amount below ₽500 allows fail open.

By Prometheus `increase` queries in a 100-second window that ended 25 seconds after the end of k6, the approximate results are: 614 successful incoming checks and 461 responses of 503 from the antifraud service, about 394 errors with the reason `redis`, and also `overloaded` errors; for Payments API, about 329 `allow` decisions and 1,303 `unknown` outcomes on the original request, with about as many fail open. The HTTP instrumentation of the Payments API client recorded an estimated 616 `TaskCanceledException` on calls to the antifraud service and 36 responses of 503. These are different stages and units of account: attempts include retries, the windows and export delays differ, and the counters must not be added up or matched as exact counts of the same payments. The extrapolation of `increase`, new series after scaling, and the window extending beyond the load limit the precision further.

The label `redis` means a caught `RedisError`; it combines timeouts and connection errors and does not establish the specific cause. Measuring CPU by container over a one-minute window does not show waiting, short peaks or the load of k6. It is known that the antifraud service and Redis had errors in this run, but it cannot be claimed that Redis was what caused all the cancellations of client requests. The antifraud service's histogram covers handled calls with different outcomes and does not include the time before the handler is entered; it cannot be used to determine the client's wait for each request.

The Aspire dashboard responded over HTTP, but the built-in browser again did not start. So the presence of an end-to-end trace Payments API → antifraud → Redis for the saved `traceId` was not confirmed. The next step is to open the dashboard in an available browser, find the saved `traceId` values, check the child spans and separately tell Redis timeouts from connection errors, and then repeat a controlled run without drops and with scaling taken into account. Global network policies and service settings were not changed; the test payments remained in the cluster. The raw results, metrics and logs are kept locally in `load/reports/antifraud-otel-20261213/`, which is excluded from Git.

### Repeated diagnostics of Redis and the saved traces

Later the Aspire dashboard was opened in a local automated browser. Two selected `traceId` values from the previous run and `721c6a77654d4a5392747b176a883b90` from a separate check were not found in the dashboard. A new test payment `01a26fe5-236b-77ac-be85-c831b9f05bdf` with explicitly enabled tracing `fbe72306fccc42cfb22b437ce2bb11af` ended as `captured`, but its trace was not found either after waiting for the export. The OTEL Collector log during the original run had partial success responses with `dropped_spans`, and the dashboard log had `Duplicate span id` errors when adding a span. This confirms that part of the telemetry was lost and that there is a problem with accepting spans, but it does not prove that this is what explains the absence of every trace ID searched for. The full logs of the antifraud service and Payments API were additionally collected with `--tail=-1`: the first sample, taken by a selector without an explicit `--tail`, contained only the last lines of the pods.

To reproduce the errors, a separate Python process was used inside `antifraud-7b7c68f754-k5mdl`, with the same `Settings.from_env()` and `connect_redis` as the application. It only read a nonexistent key, 25 GET/s for 40 s; in parallel k6 sent 25 POST/s and 10 history reads/s for 30 s. This is an additional load and a separate process with its own connection pool, not an exception log of the handler itself. Of 1,000 Redis checks 995 succeeded and 5 ended with `redis.exceptions.TimeoutError`: three while reading a response from `redis-0.redis.highload.svc.cluster.local:6379`, two while connecting. The configured timeout of operations and of connecting is 40 ms; the measured duration of these five checks is 43–123 ms, which includes scheduling delays and processing. When checked afterwards, `redis-0` reported the master role and two replicas. k6 made 1,052 requests without check errors or dropped iterations, and the p99 of POST is 702 ms.

So the repeated load confirmed timeouts both in reading from Redis and in establishing a connection. This experiment cannot establish that these were the causes of every `RedisError` of the original run, nor determine whether the delay comes from the Redis server, the network, the load on the client or scheduling on the laptop. The original handler merges the RedisError subclasses into one label and does not record the exception type. To classify the antifraud service's own errors precisely, add diagnostics of the error type and operation with bounded cardinality, cover it with tests and repeat the run; separately, look into the dashboard rejecting spans and confirm a complete trace. The test payments and the files of the run were left in the cluster.

## Checking the Redis error metrics under load, 13 December 2026

After a successful Backend CI the antifraud image `767510a1ef3a` was deployed, both replicas were ready, and Argo CD was Synced/Healthy. Two diagnostic runs of 60 seconds each were done on k3d through `load/history-comparison.js`, reading the history and creating payments of ₽100. k6 and the services ran on one laptop. During the first run the available Payments API replicas changed from 2 to 4; in the second, five-second samples showed 2; there were 2 antifraud replicas. One warm-up payment was created before the series. The raw results are in the directories `load/reports/antifraud-redis-metrics-20261213/` and `load/reports/antifraud-redis-control-20261213/`, excluded from Git.

| Profile, POST/s and reads/s | Requests / successful HTTP checks | Dropped iterations | p99 POST |
|---|---:|---:|---:|
| 25 / 10 | 2080 / 2080 | 22 | 2.76 s |
| 10 / 5 | 885 / 885 | 16 | 6.49 s |

Both runs violated the requirement of no drops. A successful POST response does not prove that the antifraud service checked the payment: payments below ₽500 allow fail open. The results are not a comparable performance test: the profiles differed, the number of replicas changed in the first one, and the laptop and the periods before and after the load affected the metrics.

Before the first run the `antifraud_redis_errors_total` series did not exist in Prometheus. In a later sample the absolute counters of the two pods showed 46 timeouts on `decision_get`, 9 on `velocity` and 4 on `decision_set`; all of them HTTP. At the same time `increase` showed zeros for these new series: the errors got into the first exported value, and there was no preceding zero point. So the values cannot be considered an exact number of events strictly within the minute of the load. The absence of a series in the first sample does not guarantee that there were no events not yet exported by that moment.

Before the second run these counters already existed; between the initial and the final samples they grew by 113 for `decision_get`, 17 for `velocity` and 9 for `decision_set`, all of the type `timeout`. A new series `connection` for `decision_get` appeared with the value 1. The samples also cover the time of waiting for the export after the load, and the first point of a new series may contain earlier events. So these differences are not exact counts of errors within the run alone. `timeout` combines read and connection timeouts; `operation` denotes the step of the check, not a network phase.

The `increase` estimate of the client metric over the 200-second window of the second run is about 214 canceled HTTP calls to the antifraud service and 37 responses of 503; the saga metric gave about 509 `unknown` outcomes with fail open. These are different units of account that include retries and background processing; they must not be added up. By 13 samples in the second run, the average CPU of each Redis pod was about 0.16–0.17 of a core and of the antifraud service 0.04 of a core; this is a rate over a one-minute window, not a measurement of network delays or short peaks. These observations do not establish where exactly the time went.

The new metric is confirmed on both pods and shows that what suffers most is reading a saved decision. But it cannot prove that the cause is the Redis server, the network or the client's scheduling; changing the timeout or the resources without further diagnostics is not justified. A repeat after the fix remains open: first, data is needed on the connect/read phases and on the state of Redis and the host, as well as a fix or a workaround for the loss of traces. The test payments remained in the cluster.

## A stepwise comparison of the antifraud service on the laptop

The command for PowerShell 7 from the project root, in a dedicated test environment with Docker Compose running and k3d stopped:

```powershell
.\load\compare-antifraud-ladder.ps1 -Fresh
```

**Every run clears the test data.** Matrix resets the payment and posting data in PostgreSQL, the payment topics and the ledger group in Kafka, and clears the antifraud service's DB in Redis. Do not run it in parallel with other tests. Plug in the power supply and keep one power mode for the whole series.

Profile 3, the hot merchant's share is 90%, the limiter is on, four Python processes, one Payments.Api. A warm-up and a measurement of 60 s each. The Matrix timeouts of 150/400 ms and the breaker parameters are kept. For a separate Matrix run, the parameters `--runs 3 --rate 300` change the incoming flow of payments. The limiter cuts part of it off before the antifraud service, so RPC/s and payments/s differ.

1. At 300 and 600 payments/s three gRPC pairs are run in the order 1/4, 4/1, 1/4. If at least one variant passes at 600, the next step is 800. If only 300 passes, we check 450. Otherwise we go down to 150.
2. The working criterion of the experiment for every repeat is at least 99% of the target rate by k6 iterations.rate, zero drops and quota violations, the k6 thresholds and the invariants met, at least 99% Allow/Deny among Request without Recovery, and fail open of at most 1% of Made. This is a selection criterion, not a change of the SLO. If the diagnostics are incomplete or the invariants are violated, the series is aborted.
3. At the highest step passed, the variant that held in all three repeats is chosen. If they are equal, we take one channel as the simpler one. If there is no suitable variant, the comparison with HTTP is postponed. Otherwise new HTTP/gRPC pairs are run at the same three steps with alternating order. In total 36 runs, at least 72 minutes without builds and recovery.
4. `load/reports/antifraud-ladder-*/` contains results.csv by repeat and summary.csv with the worst values by group. Compare within one phase. Report gives the Matrix directory with the source data. run-3a-antifraud.json keeps only full seconds; pid=0 denotes the client. PeakHttp2 is the maximum over per-second snapshots, WorkerCalls is the calls by PID, MaxLagMs is the maximum event loop delay. Container CPU is in cores; an empty value means there was no measurement. Match latencies, retries and breaker rejections with the CPU load, keeping in mind the competition with k6 and .NET on the same laptop. DeadlineExceeded by itself does not show how much time passed before Python was entered. Locating the delay takes separate measurements of the client queue and of the start of processing of each RPC.

### The original series of 5 December 2026

In the six Matrix reports at 1000 payments/s all runs violated the k6 thresholds, and the invariants held. The share of decisions is calculated from Request over full seconds. A PID with at least one RPC is considered active.

| Pair | Channels | Active PIDs | Request decisions | DeadlineExceeded | Fail open | k6 drops |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1 | 1.57% | 1054 | 48.14% | 125 |
| 1 | 4 | 3 | 23.46% | 4800 | 36.76% | 510 |
| 2 | 4 | 2 | 6.17% | 1823 | 44.92% | 0 |
| 2 | 1 | 1 | 1.72% | 1111 | 47.51% | 210 |
| 3 | 1 | 1 | 1.76% | 1047 | 47.56% | 713 |
| 3 | 4 | 4 | 15.08% | 2512 | 41.62% | 1251 |

Four channels increased the share of timely decisions in all pairs, but the distribution over processes varied. Even the best result, 23.46%, is not enough. An overloaded series gives no grounds to change the default transport. This series covers only 1000 payments/s; the results for 150, 300 and 600 payments/s, obtained on 6 December, are in [antifraud-grpc-plan.md](antifraud-grpc-plan.md).

## Stage 5: reading the history from PostgreSQL and MongoDB

### Checking the history backfill in the cluster

On 7 December 2026 a one-time backfill of the history from PostgreSQL to MongoDB was done in the local k3d cluster with the job `history-backfill-jrb29`. The History.Service image is `76ceaaad7814`. The job ended with the status `Complete` in 108 seconds; the log reports 367,110 processed final payments. This is the number of processed records, not necessarily of new documents: the backfill also updates records that are already in MongoDB.

After the backfill the responses of both APIs were compared for merchant `879976543`: the first 100 payments with the status `captured` matched in content, order and cursor. In a later sample of 10 records the responses also matched and contained a payment of ₽123 with the status `captured`. Its creation time relative to the end of the job was not confirmed separately, so this check does not by itself prove that a Kafka event was processed after the backfill. A full comparison of all 367,110 payments was not done.

On 9 December 2026 a new record after the backfill was checked separately in the same cluster. The job `history-backfill-jrb29` ended on 6 December at 21:02:32 UTC (7 December Moscow time); there were no other backfill jobs in the namespace at the time of the check. A payment `01a25a20-50f6-7934-a425-18ea393956a3` of merchant `889945674` for ₽123 was created through Payments API, and the bank declined it. At 09:26:50 UTC both APIs returned it with the status `declined`, the same amount, currency and creation time, and an empty next cursor. In the list APIs the creation time is 09:26:37.080956 UTC, that is, later than the end of the backfill; History.Service was ready. For declined payments the regular source of History.Service is the topic `payments.finalized`, so the observation confirms that a new record appears in the history after the backfill and is consistent with the event being processed through Kafka. The offset and the individual Kafka message were not recorded in this check, and other possible manual backfill runs outside the jobs that remained were not checked. The test payment remained in the cluster.

At startup the log showed a message about the missing library `libgssapi_krb5.so.2`; it did not prevent the job from connecting and finishing. A repeated load comparison on a machine with spare resources remains open: the results of the local cluster below differ noticeably between runs.

### Full reconciliation of the history

Reconciliation over all final payments is done by the `--verify` mode of History.Service ([history-service.md](history-service.md), the section on reconciliation): one PostgreSQL snapshot, a PostgreSQL → MongoDB pass by fields and a MongoDB → PostgreSQL pass, and a wait of 30 seconds for rows without a document. Success is exit code 0 and the line `History verification: OK.`. A run in the cluster checks only that the copy is intact at the moment of the run: it says nothing about read speed and proves nothing about another configuration.

On 9 December 2026 the job `history-verify-csxhn` in the local cluster did the reconciliation from 17:54:07 to 17:54:39 UTC, with the History.Service image `81c15185dd50`. The PostgreSQL snapshot had 380,797 final payments and MongoDB 380,797 documents; 380,797 matched, with 0 missing, different and extra. There was no need to wait for records catching up; no documents newer than the snapshot were found. No load series or backfill was run at the same time as the reconciliation. The job ended as `Complete`, and the log reported `History verification: OK.`.

Two earlier jobs, `history-verify-m7j8b` and `history-verify-j4sfq`, ended with an error connecting to `pg-rw`; they did not check for data differences. A separate temporary pod with the same network labels showed that right after the start PostgreSQL does not respond yet, but two seconds later a connection is available. An init container with a bounded `pg_isready` wait was added to the [job manifest](../deploy/history-verify.yaml); the successful run first saw `no response`, then `accepting connections`. This matches a delay in the readiness of the network path at pod start but does not by itself determine its exact cause. The job still must not rerun the whole reconciliation when a difference is found.

After the reconciliation a separate payment `01a25bf3-17ba-773f-98af-93a2c92bf538` of merchant `889945675` for ₽123 was created through Payments API: created on 9 December at 17:56:28 UTC, status `captured`, fee ₽2.46. The same payment was found in the History API. A separate temporary diagnostic pod read the corresponding message from `payments.captured`, partition 0, offset 39567; the consumer group `history` committed the next offset, 39568. By the History.Service code, the offset is committed after the batch is written to MongoDB. The payment remained in the cluster. This check confirms that a specific new event got through after the reconciliation but does not replace a check of all Kafka messages.

An automated test pauses the reconciliation after the PostgreSQL snapshot is created, moves a payment to a final status and writes it to MongoDB. The reconciliation counts the document as one that appeared after the snapshot and does not report an extra record. The scenario with a simultaneous working load in the cluster was not checked separately.

On 6 December 2026 the two APIs were compared through Traefik in the local k3d cluster. History.Service filled the MongoDB history from Kafka. PostgreSQL ran with three CloudNativePG instances, MongoDB with one instance. This is a measurement of a cluster on a laptop and cannot be carried over to another configuration.

Payments for merchant `879876543` were created through the API with the script [history-seed.js](../load/history-seed.js) at 30 requests/s for 60 s. Of the 1800 planned requests k6 sent 1795 and dropped five iterations; all the requests sent got 201 or 202. After the processing finished, both databases had 1795 final payments: 672 `captured`, 45 `declined`, 1078 `voided`. Before the measurement it was checked that page 80 and its next cursor matched. The rare status `declined` was about 2.5% of the set.

[history-comparison.js](../load/history-comparison.js) made 20 read requests per second and at the same time 10 payment creation requests per second for other test merchants. A third of the reads asked for the first page, a third for page 80 by a fixed cursor after 1580 records, and a third for the first page with the `declined` filter. The page size is 20. Four runs of 45 s were done in the order PostgreSQL, MongoDB, MongoDB, PostgreSQL, with a pause of 15 s between them. The data being read did not change between runs.

| Run, Moscow time | Reads | p99 of the first page, ms | p99 of page 80, ms | p99 of the rare status, ms | p99 POST /payments, ms | PostgreSQL CPU, cores | Max history lag, messages | Max p99 of the history write delay, ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1, 20:26:43–20:27:30 | PostgreSQL | 260.71 | 230.08 | 223.62 | 1248.91 | 0.535 | 2 | 2155 |
| 2, 20:27:45–20:28:31 | MongoDB | 357.85 | 425.29 | 516.90 | 1721.88 | 0.519 | 1 | 2170 |
| 3, 20:28:47–20:29:35 | MongoDB | 73.11 | 71.51 | 60.63 | 906.22 | 0.426 | 1 | 376 |
| 4, 20:29:50–20:30:38 | PostgreSQL | 114.57 | 107.94 | 140.29 | 543.42 | 0.409 | 1 | 710 |

The HTTP p99 is measured by k6 by response time, without the time to establish a connection. Every run made 1350–1352 requests, with no check errors and no dropped iterations; a write was considered accepted on 201 or 202. CPU is the average of Prometheus samples every 5 s starting from second 20 of the run, the sum of `rate(...[30s])` of the PostgreSQL containers of the three instances. The rate window at the start of the sampling partly covers the time before the run. Lag is the maximum of the sum of the history consumer's metric over the same samples, and the p99 of the write delay is the maximum estimate from the histogram over a sliding 30 s. This estimate is approximate because of the bucket boundaries and the small number of payments; the lag is reported by the running History.Service itself.

After the series the history lag was 0, the Ledger check returned `ok: true`, and there were no unbalanced payments or account mismatches. The k6 results of every run and the time windows are saved locally in `load/reports/history-20261206-deep/`; the reports directory is excluded from Git.

**Conclusion.** In these runs the response time and the write p99 differed strongly between repeats. The spread does not allow a reliable conclusion about the advantage of one database or an estimate of the performance limit. What was checked is page 80 of a set of 1795 payments and a filter with 45 matches; conclusions about large histories and rare statuses on large tables need a larger set and more series. A separate preliminary series on 91 payments gave the same limitations and is saved locally in `load/reports/history-20261206b/`.

### A repeat on 9992 payments of one merchant

On 6 December 2026 a larger series was run in the same k3d cluster. The Docker Desktop data was in `C:\Users\pc1\AppData\Local\Docker\wsl\disk\docker_data.vhdx`; free space on drive C was about 9.4 GiB at the start of the preparation and 9.1 GiB after the first six runs. Before the load it was checked that the components were ready, that metrics were arriving and that a manual PostgreSQL backup had succeeded. After the series both the history pod and MongoDB were still ready.

The test merchant `879976543` had no payments at first. The preparation through [history-seed.js](../load/history-seed.js) went in five batches of 100 s each at a set rate of 20 requests/s. k6 sent 9993 requests, one response failed the 201/202 check, and 13 planned iterations were dropped. After the processing finished, PostgreSQL and MongoDB had 9992 records each: 3157 `captured`, 306 `declined`, 6529 `voided`. The records were left in the cluster.

Before the load series all 100 pages of 100 records and their cursors were compared through both APIs, as well as all four pages of the `declined` filter. Both the data and the cursors matched. With a page of 20 records four kinds of reads were chosen: the first page, the pages after 4900 and 9400 records, which are pages 246 and 471, and the first page of the rare status `declined` (306 of 9992, about 3.1%). The content and the next cursors of all four requests matched between the databases.

[history-comparison.js](../load/history-comparison.js) set 20 reads/s, split evenly between the four requests, and in parallel 10 POST /payments per second for other merchants. Every run lasted 60 s, with a pause of 15 s. The original order was PostgreSQL, MongoDB, MongoDB, PostgreSQL, PostgreSQL, MongoDB. In the first run k6 dropped two iterations and violated the strict threshold `dropped_iterations == 0`, so the first pair was not included in the final three pairs. To replace it, one more PostgreSQL run and one more MongoDB run were added. The results of the failed pair are kept in the table.

| No., Moscow time | Reads | p99 first, ms | p99 page 246, ms | p99 page 471, ms | p99 declined, ms | p99 POST, ms | PostgreSQL CPU, cores | Max lag, messages | Max p99 of the history write, ms | Dropped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1, 21:44:31–21:45:33 | PostgreSQL | 1123 | 1466 | 1339 | 1413 | 3864 | 0.702 | 7 | 4496 | 2 |
| 2, 21:45:48–21:46:49 | MongoDB | 371 | 305 | 325 | 291 | 2808 | 0.580 | 2 | 1680 | 0 |
| 3, 21:47:04–21:48:06 | MongoDB | 75 | 54 | 65 | 90 | 494 | 0.418 | 1 | 926 | 0 |
| 4, 21:48:21–21:49:24 | PostgreSQL | 77 | 73 | 85 | 98 | 509 | 0.495 | 1 | 471 | 0 |
| 5, 21:49:39–21:50:40 | PostgreSQL | 41 | 50 | 26 | 52 | 548 | 0.342 | 1 | 483 | 0 |
| 6, 21:50:55–21:51:59 | MongoDB | 47 | 28 | 34 | 39 | 336 | 0.365 | 1 | 675 | 0 |
| 7, 21:53:15–21:54:17 | PostgreSQL | 285 | 335 | 270 | 297 | 1369 | 0.449 | 1 | 467 | 0 |
| 8, 21:54:32–21:55:35 | MongoDB | 1492 | 1107 | 1006 | 1545 | 4951 | 0.478 | 1 | 4559 | 0 |

HTTP p95, ms, in the order "first / page 246 / page 471 / declined / POST" by run: 1: 662 / 694 / 616 / 707 / 2501; 2: 161 / 146 / 156 / 197 / 906; 3: 48 / 36 / 37 / 56 / 270; 4: 43 / 42 / 50 / 54 / 279; 5: 29 / 27 / 19 / 29 / 220; 6: 23 / 17 / 21 / 31 / 205; 7: 100 / 85 / 76 / 87 / 426; 8: 613 / 669 / 598 / 725 / 2044.

All requests sent in the comparison series passed the HTTP checks: 200 for reads, 201 or 202 for creating a payment. The other seven runs had no dropped iterations. The POST figure is the HTTP response time, including 202, not a separate duration of the write to PostgreSQL.

CPU is the average of samples every 5 s over the window from second 30 to the end of the run, the sum of `rate(...[30s])` of the PostgreSQL containers of all three instances. Lag is the maximum of the sum of the History.Service partition metrics over the same samples. The history delay is the maximum p99 of the histogram over a sliding 30 s; the estimate depends on the buckets, the number of observations and the clock difference. Short peaks between samples may be missed.

After the series the history lag metric showed 0, the Ledger check returned `ok: true`, and the test merchant's pages remained identical. Free space on C after the first six runs was 9.09 GiB. The raw k6 results, cursors and time windows are kept locally in `load/reports/history-large-20261206/`, which is excluded from Git.

Over the two clean pairs of the original series and the additional pair the spread remains large. In the last MongoDB run both the read latencies and the p99 of POST grew, the latter to 4.95 s. These measurements do not allow the cause of the overall slowdown to be established or a reliable conclusion to be made about the advantage of one database. The data is enough to check a specific set and its cursors but not to estimate the performance limit or histories much larger than 10,000 records.

### A preliminary repeat on the same laptop

On 7 December 2026 one paired run was done in the same k3d cluster: first PostgreSQL, then MongoDB. The profile is the same: 20 reads/s of four types and 10 POST/s for 60 seconds each, with test payments for other merchants. The saved cursors correspond to the original set; after the previous series the merchant got one more payment, so the page numbers relative to the current beginning of the history may differ. Before the series, both APIs returned 20 records and the same next cursor for `declined`; the full comparison was not repeated.

| Source | p99 first, ms | p99 middle, ms | p99 deep, ms | p99 declined, ms | p99 POST, ms | Dropped iterations |
|---|---:|---:|---:|---:|---:|---:|
| PostgreSQL | 964 | 1020 | 1230 | 1020 | 3790 | 2 |
| MongoDB | 792 | 945 | 1020 | 1200 | 3810 | 0 |

All requests sent passed the HTTP checks. But the drops in the PostgreSQL run violated the criterion `dropped_iterations == 0`, so the pair is not suitable for a reliable performance comparison. This is one preliminary repeat, not several independent pairs; the PostgreSQL CPU and the history lag were not measured during it. Before the series the k3d nodes together consumed about 5.1 cores by `kubectl top nodes`; after it History.Service and MongoDB were still ready, and about 8.4 GiB was free on drive C. The k6 results are saved locally in `load/reports/history-repeat-20261207/` and are not in Git. Further series on the laptop should be read with the same resource limitations.

### The repeat of 9 December: the series was stopped

On 9 December a preliminary series was started on the same laptop at 20 reads and 10 payment creation requests per second, 60 seconds per source. Before the load the first, middle and deep pages and the first `declined` page came back identical from both APIs: 20 records each and the same next cursor. The cursors of the set of merchant `879976543` from the previous series were used; their position relative to the beginning of the history may have changed. Before the tests were started, about 5.4 GiB was free on C; at the start of the two runs it was 6.30 and 6.47 GiB. Right before this, while tests were running in parallel, a preliminary request to the PostgreSQL API got a 500 because of a timeout connecting to PostgreSQL; after the tests finished, the page comparison passed. The cause of the timeout was not established separately.

| Run | Reads | p99 first / middle / deep / declined, ms | p99 POST, ms | PostgreSQL CPU, cores | Max history lag | Max p99 of the history delay, ms | Check errors / drops |
|---|---|---|---:|---:|---:|---:|---|
| 1 | PostgreSQL | 804 / 971 / 976 / 847 | 3039 | 0.480 | 2 | 4921 | 0 / 0 |
| 2 | MongoDB | 4684 / 4142 / 3836 / 5499 | 10001 | 0.595 | 19 | 9824 | 11 / 54 |

In the second run all read checks passed, but 11 payment creation requests failed the 201/202 check; the log has POST timeouts after 10 seconds. A client timeout does not by itself prove that the payment was not created. The share of passed checks is 1735 of 1746; k6 dropped 54 planned iterations. The series was stopped: the third run, on MongoDB, had started and was interrupted after about two seconds, and its results were not used for the comparison. The test payments remained in the cluster.

CPU is the average of seven Prometheus samples every 5 s from second 30 to the end of each run, the sum of the CPU of the PostgreSQL containers. Lag and the p99 of the history delay are the maximums of the same samples; p99 is estimated from a histogram and depends on the bucket boundaries and the number of observations. After the stop four Payments API pods, History.Service, MongoDB and two Ledger replicas were ready, and Argo CD was `Synced` and `Healthy`; free space on C was about 13 GiB. `/invariants` returned `ok: true` and zeros for unbalanced payments, account mismatches and a wrong number of postings. The results and the run windows are saved locally in `load/reports/history-repeat-20261209/`, excluded from Git. Because of the errors and drops the second run does not meet the comparison conditions: no conclusion about the advantage of MongoDB or PostgreSQL can be made from this pair.

### Timeout diagnostics and the repeated series of 9 December

#### Diagnostics of individual POSTs

The scenario [history-comparison.js](../load/history-comparison.js) supports an optional mode `TRACE_DIAGNOSTICS=1`. For every POST it builds a new W3C `traceparent` with the sampled flag **before sending**. This makes it possible to look for the trace even after a client timeout, when there is no response with the payment ID. In ordinary runs the header and the diagnostic records are not added. The mode is meant for the test environment: it requests tracing of all POSTs and can change the load noticeably, so its results should not be mixed with ordinary measurements.

If a POST did not end with 201/202 or its full time (`blocked + duration`) reached `DIAG_SLOW_MS` (1000 ms by default), k6 prints `POST_DIAG` with the UTC start time, `traceId`, `merchantId`, the idempotency key, the HTTP code and error, the payment ID from the JSON response if one was received, and the k6 timings. `DIAG_SLOW_MS=0` prints all POSTs. These are the client's timings: they do not split the processing between the internal services. `--console-output` saves the k6 lines to a local file; the directory `load/reports/` is excluded from Git. The log contains identifiers and idempotency keys, so store it as diagnostic data.

Once a Payments API with this feature is rolled out, the server span of a payment contains the attribute `payment.id` after a successful insert or after a repeated payment is found. If an error happened before the insert, the attribute may be missing. For a short check on the data set in this cluster, if the local `cursors.json` from the earlier measurement is still there:

```powershell
cd E:\Projects\Highload
New-Item -ItemType Directory -Force load/reports/history-trace | Out-Null
$c = Get-Content load/reports/history-large-20261206/cursors.json -Raw | ConvertFrom-Json
$run = "trace-$([guid]::NewGuid().ToString('N').Substring(0,8))"
$log = "load/reports/history-trace/$run.log"
k6 run --console-output $log -e BASE_URL=http://localhost:8080 -e SOURCE=postgres -e MERCHANT=879976543 -e "DEEP_CURSOR=$($c.after_page_94)" -e "RUN_ID=$run" -e RATE=1 -e WRITE_RATE=1 -e DURATION=5s -e TRACE_DIAGNOSTICS=1 -e DIAG_SLOW_MS=0 load/history-comparison.js
Get-Content $log | Select-String POST_DIAG
```

The check creates test payments in the cluster. For another set, first get a valid API cursor of the corresponding merchant. To open the Aspire Dashboard for a search by `traceId`, run in a separate PowerShell window:

```powershell
kubectl -n highload port-forward svc/dashboard 18888:18888
```

Open `http://localhost:18888`, the traces section, and find the `traceId` from `POST_DIAG`. Inside the trace look at the span of the incoming HTTP request, its SQL commands and the outgoing HTTP calls to the bank and the antifraud service; whether specific child spans are present depends on which steps the request managed to do and which components are instrumented. For a record without a response, check the outcome by the pair `merchantId` and `idempotencyKey` in PostgreSQL without creating a new payment. For example, substitute the numeric merchant ID from the record and find the key you need among its latest payments:

```powershell
[long]$merchant = 880000000
$primary = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $primary -c postgres -- psql -U postgres -d payments -c "SELECT id, merchant_id, idempotency_key, status, created_at FROM payments WHERE merchant_id = $merchant ORDER BY created_at DESC LIMIT 20;"
```

Compare the key with the `POST_DIAG` record; use only the numeric merchant ID. A client timeout does not mean that there is no payment or that it will not finish later. A trace is not guaranteed either: the request may not have reached Payments API, the process may have ended before the export, and the telemetry queue or the dashboard's limited storage may have lost data. The Aspire Dashboard keeps traces in memory: they are lost when it restarts; persistent trace storage was not added in this scenario. Waiting for a connection from the pool, for example, may have no SQL span of its own, so the absence of a long span does not prove that this step did not delay the request. Do not put IDs and keys into metric labels: they belong to individual requests, not to aggregates.

Checks of the diagnostic mode with a local HTTP stub (Node.js and k6 are needed; the cluster and test payments are not used):

```powershell
node --test tests/load/history-diagnostics.test.cjs
```

For the stopped MongoDB run the k6 p99 of waiting for a response was 8.19 s and the p99 of establishing a connection about 6 ms: most of the measured latency was waiting for the response, but this metric does not point to a specific service. The Payments API logs that remained show 503s from the antifraud service and a message about a delayed Redis call during the run; Kubernetes also recorded a timeout of the MongoDB readiness probe. Several components had delays, but these observations do not prove the cause of the specific POSTs that timed out: the identifiers of those requests and complete traces were not saved. Prometheus samples with a step of 15 s showed no growth of `db_client_connection_npgsql_pending_requests`; short waiting between samples cannot be excluded.

After the parallel tests finished, the PostgreSQL cluster was healthy, History.Service and Payments API were ready, and the pages of both APIs matched. The node load by `kubectl top nodes` before the new series was about 2 cores in total, and free space on C was 12.86 GiB. The profile of 20 reads and 10 POST/s, 60 s each, was repeated:

| Source | p99 first / middle / deep / declined, ms | p99 POST, ms | PostgreSQL CPU, cores | Max history lag | Max p99 of the history delay, ms | Errors / drops |
|---|---|---:|---:|---:|---:|---|
| PostgreSQL | 904 / 959 / 1088 / 1155 | 2120 | 0.592 | 11 | 4400 | 0 / 0 |
| MongoDB | 1827 / 1846 / 1809 / 1829 | 8469 | 0.556 | 15 | 4931 | 2 / 9 |

Both failed requests were POSTs with a 10 s timeout; the read requests returned 200. With such a timeout the outcome of creating the payment is unknown without a check by the idempotency key. The first timeouts were at the start of the second run. In Prometheus samples with a step of 5 s over its first 30 seconds the queue waiting for an Npgsql connection stayed at zero, but this does not exclude short peaks or waiting elsewhere. The antifraud service's 503s in the collected log were also seen closer to the end of the run; they cannot be considered the cause of the two early timeouts. By the metric, the number of available Payments API replicas changed from two to four during the series, which further limits comparability. After the second attempt violated the thresholds, the series was stopped; the advantage of one database was not assessed from this pair.

To check the effect of intensity, a separate series was run at **5 reads and 3 POST/s**, also 60 s each, in the order PostgreSQL, MongoDB, MongoDB, PostgreSQL. All checks passed, and there were no dropped iterations:

| Run | Source | p99 first / middle / deep / declined, ms | p99 POST, ms | PostgreSQL CPU, cores | Max history lag | Max p99 of the history delay, ms |
|---|---|---|---:|---:|---:|---:|
| 1 | PostgreSQL | 42 / 40 / 52 / 50 | 280 | 0.205 | 1 | 486 |
| 2 | MongoDB | 21 / 19 / 52 / 29 | 210 | 0.156 | 1 | 694 |
| 3 | MongoDB | 38 / 27 / 24 / 47 | 423 | 0.268 | 1 | 489 |
| 4 | PostgreSQL | 21 / 20 / 38 / 28 | 240 | 0.165 | 2 | 491 |

At the reduced load each run made 481–482 requests, of which about 75 were reads of each type, so p99 is unstable. In the samples from the second half of each run two Payments API replicas were available. CPU is the average of the sum of the PostgreSQL containers over samples every 5 s from second 30; lag and the p99 of the history delay are the maximums of these samples, with p99 estimated from a histogram. The series shows that there were no errors in these four runs, but the smaller profile and the change in the number of replicas do not allow it to be carried over to 20/10 or a conclusion about the performance limit to be made.

After the loads stopped, PostgreSQL, MongoDB, History.Service, Ledger and Payments API were ready, and Argo CD was `Synced` and `Healthy`. The history lag and the outbox age were zero by the current metrics; `/invariants` returned `ok: true` without violations. The test payment records remained in the cluster. The raw results and logs are available locally in the directories `load/reports/history-repeat-20261209b/` and `load/reports/history-repeat-20261209c/`, excluded from Git. A repeatable link with a more intensive load was found, but the root cause of the POST delay was not established; that takes request identifiers and complete traces, or additional controlled measurements.

### Checking failures of History.Service and MongoDB, 13 December 2026

The drill was done on the local k3d with the History.Service build `903b9785dd93`. Before it Argo CD was `Synced / Healthy`, and History.Service and MongoDB had one ready replica each. The check created test payments of separate merchants; the records remained in the cluster. The source logs and the load summaries are in the directory `load/reports/history-failover-20261213/`, excluded from Git.

During `kubectl rollout restart deployment/history-service` there was a load of 2 requests/s for 60 seconds (13:25:59–13:27:00 UTC, including the start of k6) for merchant `889945679`. All 120 requests were accepted and the k6 checks passed; after it finished, two pages of both APIs matched in fields and cursors for 120 unique payments. This is a check of an ordinary rolling update of a Deployment: it does not prove how the service behaves when the process is killed suddenly or when all instances are guaranteed to be absent.

Then the Argo CD synchronization was suspended for a while and the MongoDB StatefulSet was scaled to zero without deleting the volume. The pod was absent from 13:27:30 until readiness was restored at 13:27:53 UTC. During the unavailability the payments API accepted 12 test payments of merchant `889945680` with HTTP 201; the History API answered 503. The History.Service log recorded an error writing to MongoDB. After the MongoDB replica and the Argo CD synchronization were brought back, all 12 payments appeared in both APIs: the fields and cursors matched, and the IDs are unique. The recovery is confirmed by the `Synced / Healthy` state and the readiness of the services.

After both scenarios `kafka-consumer-groups.sh --describe --group history` showed a lag of 0 on all eight partitions of each of the topics `payments.captured` and `payments.finalized`. The total Prometheus metric temporarily included a stale series of the deleted History.Service pod with a lag of 1, so the current lag was checked by the Kafka offsets. The full two-way reconciliation `history-verify-h9chl` compared 384,300 final PostgreSQL payments with 384,300 MongoDB documents: 0 missing, different and extra. The uniqueness of the documents and the absence of losses are confirmed as of the reconciliation; how often one event was processed again was not measured. That the offset is not committed before a successful write is checked separately by the automated test `While_MongoDB_Does_Not_Answer_Nothing_Is_Committed_And_The_Batch_Is_Written_After`.

### Backfilling the history at the same time as payments, 13 December 2026

In the local k3d cluster Argo CD was `Synced / Healthy`, History.Service and MongoDB were ready, Payments API had two replicas, PostgreSQL 3/3. The History.Service image `ghcr.io/zr-roman/history-service:903b9785dd93` was used; about 8.6 GiB was free on drive C before the test. The job `history-backfill-z6zlx` was started without clearing MongoDB: it did an upsert of the existing history from a PostgreSQL snapshot, not a rebuild of an empty database. The job ran from 13:10:03 to 13:10:51 UTC and processed 383,807 payments.

In parallel, `load/history-seed.js` was run through the ordinary Payments API for a separate merchant `889945678`: 3 requests/s, 120 seconds, from 13:10:25 to 13:12:26 UTC. This is the time the command was started, not the exact time of the first k6 request; by PostgreSQL, 76 payments were created before the job ended, and 75 of them had a final status by that moment (by `updated_at`). In total 361 requests were accepted, the k6 checks passed, and the report has no HTTP errors or dropped iterations. The final statuses: 278 captured, 16 declined, 67 voided. The records were left in the cluster.

After the load the first four pages of the PostgreSQL API and History.Service matched in fields and cursors for all 361 payments. Then the two-way job `history-verify-ff666` checked 384,168 final PostgreSQL payments and as many MongoDB documents: 384,168 matched, with 0 missing, different and extra documents. History.Service and Payments API stayed ready, and Argo CD was `Synced / Healthy`.

The estimate of the p99 of `history.lag` for the window from the start of the load to 15 seconds after its end is about 736 ms, obtained with `histogram_quantile(0.99, sum by (le) (increase(history_lag_milliseconds_bucket{job="history-service"}[135s])))`; the maximum of the estimates over a sliding two-minute window in five-second samples is about 2.42 s. The maximum observed total consumer lag is 1 message, and at the end it is 0. The histogram counts the time from the final status to the write to MongoDB, repeats included, not the time from the HTTP request to the display in the browser. The scrape interval, the histogram buckets, Prometheus interpolation and the small sample limit the precision; `increase` estimated about 378 observations, not an exact counter for the test merchant. The window may include other events. On this profile the estimate is below 5 seconds, but this is one run on a shared laptop with about 26 seconds of overlap with the backfill job, not a confirmation of the criterion at other loads.

The local source k6 results and Prometheus samples are in `load/reports/history-overlap-20261213/`; the directory is excluded from Git. Repeating this takes a separate series with the same settings and controlled conditions. This experiment does not check rebuilding an empty or damaged MongoDB under load.

### Checking the history delay on the chosen profile, 13 December 2026

For a preliminary check the step of 5 payment creation requests/s and 10 MongoDB read requests/s was chosen: the laptop had sustained it before, while the profile of 10 POST/s and 20 reads/s gave timeouts. This is a profile chosen for the experiment, not an agreed production SLO or a limit load. Three runs of 120 seconds were done through `load/history-comparison.js`: reading the first, middle and deep pages and the `declined` page of merchant `879976543`; writing to test merchants with a separate `RUN_ID`. Before the series k3d was `Synced / Healthy`, PostgreSQL 3/3, MongoDB and History.Service ready, Payments API 2/2, with about 8.3 GiB free on C. Prometheus collected the metrics; the generator and the services shared the resources of one laptop.

| Repeat | Requests in total | k6 errors / drops | Estimated p99 of the history write | Extrapolated number of observations | Max lag by samples | Available Payments API replicas by samples |
|---|---:|---:|---:|---:|---:|---|
| 1 | 1802 | 0 / 0 | 1.095 s | 659 | 1 | 2–3 |
| 2 | 1802 | 0 / 0 | 0.248 s | 611 | 1 | 2–4 |
| 3 | 1802 | 0 / 0 | 0.356 s | 647 | 1 | 2 |

The k6 checks accepted 201/202 for creation and 200 for reads. By PostgreSQL, all 1803 payments of the series became final: 1764 captured and 39 declined. After the load the committed offsets of the `history` group matched the log ends on all 16 partitions of `payments.captured` and `payments.finalized`. The full two-way reconciliation `history-verify-rcpht` found 386,103 matching final payments and documents, with 0 missing, different and extra.

p99 is the Prometheus estimate `histogram_quantile(0.99, sum by (le) (increase(history_lag_milliseconds_bucket{job="history-service"}[135s])))` at the moment 15 seconds after each run. It measures the time from the final status to the MongoDB write, not to the API response or the display in the browser. The window partly extends beyond the load; `increase` extrapolates from samples, so the numbers of observations are approximate and may include other events. The p99 values depend on the histogram buckets. The maximum lag and the number of replicas are from samples every 5 seconds; short changes between them are not excluded.

In all three observations p99 is below 5 seconds on the chosen profile. But HPA changed the number of replicas in the first two runs, so they cannot be considered done in fully identical conditions or used for an estimate of the limit. This result does not confirm p99 for another or a higher load; the criterion from [item 11](backlog.md#11-load-criteria-and-restoring-the-history) stays open until a target load is chosen and the runs are repeated in stable conditions. The test payments remained in the cluster. The raw k6 results and the Prometheus queries are kept locally in `load/reports/history-target-20261213/`, excluded from Git.

### A repeated check of the delay with a stable number of replicas, 13 December 2026

The preliminary profile was repeated on the local k3d: 5 POST/s and 10 MongoDB history reads/s, three runs of 120 seconds, the same four kinds of pages of merchant `879976543`. The service and k6 shared the laptop's resources. The Payments API and History.Service images had the tag `903b9785dd93`. For the time of the series the Payments API HPA was limited to two replicas and the Argo CD synchronization was suspended; afterwards the original range of 2–4 and the synchronization were restored. By 25 Prometheus samples every 5 seconds in each run, two Payments API replicas and one History.Service replica were available; short changes between samples are not excluded.

| Run | Requests / successful checks | Errors / drops | Estimated history p99 | Approximate number of observations | Max lag by samples |
|---|---:|---:|---:|---:|---:|
| 1 | 1802 / 1802 | 0 / 0 | 469 ms | 647 | 1 |
| 2 | 1802 / 1802 | 0 / 0 | 424 ms | 671 | 1 |
| 3 | 1802 / 1802 | 0 / 0 | 398 ms | 596 | 1 |

p99 is calculated with `histogram_quantile(0.99, sum by (le) (increase(history_lag_milliseconds_bucket{job="history-service"}[135s])))` after a 15-second wait, and the number of observations with the corresponding `increase` of the counter. This is the delay from the final status to the write to MongoDB, not to the display in the browser; the window and the Prometheus extrapolation may capture events outside the load, and the number of observations is approximate. Interpolation over buckets and metric scraping limit the precision. The maximum lag is taken from five-second samples, not continuously.

After the series the lag of the `history` group was zero on all 16 partitions of the two topics. The full reconciliation `history-verify-zwzjp` found 388,627 matching final payments and documents, with nothing missing, different or extra. The main services are ready, and Argo CD is Synced/Healthy. The test payments created are kept. The raw results and the scenario of the series are kept locally in the directory `load/reports/history-stable-20261213/`, excluded from Git.

All three estimates are below 5 s on this profile. The profile was accepted as sufficient to finish the stage. This does not confirm the criterion for a higher load, a production environment or other hardware; studying a higher load is left as a separate item.

### Comparable runs after the full reconciliation

On 9 December 2026, after the two-way reconciliation and the check of a new Kafka message, runs were done at **10 reads and 5 POST/s**, 60 seconds each, with a pause of at least 15 seconds. Before the series the first, middle and deep pages and the `declined` page of merchant `879976543` matched in both APIs in 20 records each and the next cursor. Previously saved cursors were used; their position relative to the beginning of the history may change. The read source alternated in the order PostgreSQL / MongoDB / MongoDB / PostgreSQL / PostgreSQL / MongoDB. All six runs passed the HTTP checks without drops, but HPA changed the number of available Payments API replicas in the first four runs: by Prometheus samples, 2→4, 4, 4→3 and 2 respectively. They were not included in the comparable pairs.

The last pair was supplemented with two more pairs in reverse order; the table contains three pairs. Prometheus samples every 5 seconds during each of these runs showed two available Payments API replicas. This check may miss short changes between samples. The initial state: Argo CD `Synced`/`Healthy`, PostgreSQL 3/3, History.Service and MongoDB ready, about 8.97 GiB free on drive C. The images were Payments API `415c6c3577ac` and History.Service `81c15185dd50`.

| Pair | Source | p99 first / middle / deep / declined, ms | p99 POST, ms | PostgreSQL CPU, cores | Max history lag | Max p99 of the history delay, ms |
|---|---|---|---:|---:|---:|---:|
| 1 | PostgreSQL | 46 / 32 / 46 / 52 | 440 | 0.370 | 1 | 563 |
| 1 | MongoDB | 92 / 108 / 129 / 92 | 514 | 0.407 | 1 | 487 |
| 2 | MongoDB | 66 / 46 / 60 / 63 | 430 | 0.328 | 1 | 563 |
| 2 | PostgreSQL | 24 / 20 / 32 / 21 | 210 | 0.277 | 0 | 469 |
| 3 | PostgreSQL | 24 / 20 / 18 / 29 | 249 | 0.269 | 1 | 408 |
| 3 | MongoDB | 38 / 30 / 33 / 42 | 271 | 0.236 | 1 | 703 |

All six rows of the table have zero check errors and zero dropped iterations, with about 900–902 requests per run. The pages read were identical before the series, and the write flow used other test merchants. The p99 for each type of read is calculated from about 150 requests and is therefore sensitive to single delays. CPU is the average of the sum of the PostgreSQL containers over samples every 5 s from second 30 to the end of the run; `rate` uses a window of 1 minute, so the start of the window covers time before the run. Lag and the p99 of the history delay are the maximums of the samples over the same period, and p99 is approximate because of the histogram buckets. The metric of requests waiting for an Npgsql connection was absent after the rollout: it cannot be considered zero.

In these three pairs the PostgreSQL read p99 is lower than MongoDB's, but the platform and k6 share the resources of one laptop, the sample is small, and the conditions are not fully isolated. The result applies only to the given set and profile; it does not support a claim that one database is better in general or about the performance limit. The test payment records remained in the cluster. The raw results of the first six runs and of the four additional ones are saved locally in the directories `load/reports/history-verified-20261209/` and `load/reports/history-controlled-20261209/`, excluded from Git.

## Rebuilding a new database and a sudden stop of History.Service, 13 December 2026

The image `ghcr.io/zr-roman/history-service:903b9785dd93` was used on the local k3d. Separate databases `history_drill_20261213` and `history_drill_empty_20261213` were created in the running MongoDB instance, along with separate Kafka groups and a temporary History.Service instance. The main database `history` and the main consumer were not replaced. Neither database existed before its run started. The isolation is logical: MongoDB, Kafka, PostgreSQL and the laptop's resources are shared.

In the first run, at 3 payments/s for two minutes, 360 requests were accepted without check errors. The job `history-backfill-xstkg` processed 386,129 final payments in 85 seconds. The test pod was forcibly deleted at 13:59:40 UTC and the new container was started at 13:59:48 UTC; 22 test payments were created in between. The new consumer group read the retained events; before the backfill started, it had written 2,296 documents to the new database. After the load ended, `history-verify-m9k8q` compared 386,463 documents with PostgreSQL: nothing missing, different or extra.

In the second run the new database did not exist right before `history-backfill-q4vld` was created; the backfill container started at 14:02:41 UTC and the test consumer of the new group at 14:02:42 UTC. The job took 85 seconds and processed 386,473 payments. On a profile of 3 payments/s over two minutes 361 requests were accepted without check errors or dropped iterations. All 361 test payments reached a final status. After the load the group's lag on the eight partitions of each of the topics `payments.captured` and `payments.finalized` was zero. The full reconciliation `history-verify-f7vns` matched 386,824 PostgreSQL and MongoDB records with nothing missing, different or extra.

Forcibly deleting the pod checks recovery after an instance stops unexpectedly, but it does not guarantee a stop at a specific moment between the write to MongoDB and the commit of the offset. The check does not imitate the loss of the whole MongoDB instance or damage to its storage and does not confirm the target p99 at another load. The test payments and both databases were kept for inspection, and the temporary deployments and network rules were deleted; the main services are ready, and Argo CD is Synced/Healthy. The local source files of the load are in `load/reports/history-isolated-20261213/`, excluded from Git.

## Webhooks: preliminary load checks, 15 December 2026

The k3d cluster and k6 ran on one laptop with an Intel i5-8250U. `k6 2.2.0`, Go 1.27.0, HEAD `74f109eedebc`; the measurement scenarios were local changes at the time of the run. Images: Payments API `903b9785dd93`, webhook-service and webhook-sink `f1ea3c8fcdea`. Before the series a backup `pg-webhook-load-preflight-20261215` was created with the status `completed`; the previous scheduled backup ended with an error, whose cause was not established during these checks. Drive C: had about 8.3 GiB free before the series and about 8.2 GiB after it. Data and topics were not cleared.

Every k6 run used an open load model, 60 seconds and three separate ordinary merchants with a subscription. The ordinary flow got 3 payments/s. Three pairs went in the order A–B, B–A, A–B. What was checked: the final payments in PostgreSQL, the delivery records and the corresponding events in the sink, which accepts only correctly signed requests. The number of available replicas at the start and end of each run: 2 for Payments API, 1 for webhook-service when it was on. A change in the number of replicas between these snapshots is not excluded. The generator's load and resources were not profiled separately.

### Payment intake with webhook-service and without it

Profile A: during the load webhook-service was scaled to zero and the events stayed in Kafka; after the run the service was turned on and the queue was reconciled. Profile B: the service was running during the load. In both cases the subscriptions already existed and the other components were running. This compares a running and a stopped consumer with its deliverer; Payments API kept publishing events to Kafka in both variants.

| Repeat | A: p99 of the payment response, ms | B: p99 of the payment response, ms | A: payments / delivered | B: payments / delivered |
|---|---:|---:|---:|---:|
| 1 | 288.73 | 199.66 | 181 / 181 | 180 / 180 |
| 2 | 942.48 | 387.09 | 181 / 181 | 180 / 180 |
| 3 | 507.39 | 296.30 | 181 / 181 | 181 / 181 |

The medians of p99 are 507.39 ms without webhook-service and 296.30 ms with it. The measured difference is −41.6%, but because of the spread and the shared laptop it does not prove that turning the service on speeds up Payments API. In all repeats the ordinary flow had only 201 responses: zero 202, 429, other errors and dropped iterations. After recovery all 1084 notifications were delivered on the first attempt with HTTP 204, and all were found in the sink. In profile A two of the three p99 estimates exceeded the 500 ms threshold from the stage 3 scenario.

### Ordinary merchants and a slow hot receiver

Profile A: only ordinary merchants, 3 payments/s. Profile B: the same ordinary flow plus 1 payment/s of a separate hot merchant to a temporary sink in `hang` mode. So the total flow in B is higher by 1 payment/s: the effect of a slow receiver cannot be fully separated from the additional load on the platform. New test merchants were used for every run. In the table the delivery delay is the p99 from the creation of a `deliveries` record to its transition to `delivered`, not the full delay from the creation of the payment.

**A limitation of the hot receiver check:** these runs checked that the hot merchant had a queue and that the sink was configured in `hang` mode, but the counter of requests the sink actually accepted was not saved. So it cannot be claimed that at least one request reached the hanging handler: the observed queue could have had another cause. The numbers are kept as preliminary, and checking the effect of a receiver that really hangs remains open.

| Repeat | A: payment p99, ms | B: payment p99, ms | A: delivery p99, ms | B: delivery p99, ms | Ordinary deliveries A / B |
|---|---:|---:|---:|---:|---:|
| 1 | 268.70 | 666.16 | 944.27 | 1300.78 | 181 / 181 |
| 2 | 749.09 | 755.08 | 891.66 | 1069.94 | 181 / 180 |
| 3 | 665.43 | 935.26 | 919.22 | 1329.77 | 181 / 181 |

The median p99 of ordinary merchants' payments is 665.43 ms in A and 755.08 ms in B (+13.5%); of deliveries, 919.22 and 1300.78 ms respectively. This is an observation for the pilot profile, not a proven causal estimate. All 1085 ordinary notifications were delivered on the first attempt with HTTP 204 and found in the sink; the ordinary flow had no dropped iterations, 202, 429 or other errors. In every B all 61 payments of the hot merchant got 201, and all 61 corresponding deliveries were waiting in the queue; after the test subscriptions were turned off, 183 records were moved to `dead` with `subscription_disabled` and left in the database. The queue of ready ordinary deliveries in snapshots every 10 seconds was 0–6 records, but a one-minute run does not check that there is no steady growth on a five-minute profile. The p99 estimates of ordinary payments exceeded 500 ms in all B runs and in two of the three A runs.

### A backlog of 100,000 deliveries on a dedicated PostgreSQL instance

On an isolated PostgreSQL 17 the existing `EXPLAIN ANALYZE` of the actual `claim` was repeated: in three repeats with a busy URL 7 delivery rows each were scanned in 3.153 / 1.900 / 2.108 ms, and after the URL was freed 6 rows each in 1.236 / 1.500 / 2.007 ms. This is a plan on a specific data set, not a distribution of latencies under load.

An additional synthetic test, `Test_Queue_Storage_Experiment`, compared an empty backlog with 100,000 `pending` behind a busy URL. In every repeat 200 ready tasks for ten ordinary merchants were created in advance; four parallel workers of two `Runner` instances called `claim` and `finish` with a successful 204 result without HTTP. An additional transaction measured the wait for the advisory lock and took part in the contention itself. In the table p99 is measured over 200 `claim` and `finish` operations and about 103–104 probes of waiting for the lock; this is a short closed profile, not five minutes of load and not k3d.

| Repeat / profile | p99 claim, ms | p99 finish, ms | p99 of the wait for the probe lock, ms | Time to process 200, s |
|---|---:|---:|---:|---:|
| 1 / no backlog | 173.60 | 284.97 | 157.56 | 6.90 |
| 1 / backlog 100k | 331.32 | 247.70 | 188.32 | 7.49 |
| 2 / backlog 100k | 163.62 | 133.29 | 118.37 | 5.66 |
| 2 / no backlog | 163.47 | 104.16 | 137.01 | 5.55 |
| 3 / no backlog | 155.38 | 113.42 | 89.24 | 5.48 |
| 3 / backlog 100k | 162.06 | 144.04 | 116.79 | 5.84 |

All tasks of ordinary merchants in this isolated series finished. The estimates of the probe wait exceeded the preliminary 50 ms in all repeats, including the profile without a backlog. Because of the added probe client, the small number of samples and the different environment, this neither confirms nor refutes that the threshold is met in the cluster. The first synthetic series partly coincided with a backup and is not in the table: its p99 of the probe lock in the order "no backlog / backlog" was 772 / 930, 87 / 108 and 234 / 549 ms. The repeated table above was obtained after the backup finished, with alternating order.

The raw k6 results and the queue snapshots are kept locally in the directories `load/reports/webhook-pilot-20261215-171345/` and `load/reports/webhook-overhead-20261215-172523/`, excluded from Git; the ten-second trial pair is in `webhook-pilot-20261215-171002/`. After the scenario was moved, an additional technical pair of 5 seconds each was run (`webhook-pilot-20261215-173749/`): ordinary deliveries 16/16 in each run, and five more hot deliveries were moved to `dead` after the cleanup. This pair is not in the tables. The final state: the test subscriptions are off, the temporary sink and network rules are deleted, the original webhook-service address list is restored, Argo CD is `Synced` / `Healthy`, and the active queue is empty. The test payments and deliveries are kept. The commands and the limitations of repeating this are in [WebhookPilot](../load/WebhookPilot/README.md).

The full criterion of the stage remains open: it needs measurements with the working load and the generator's resources, as well as the separate profile from [backlog, item 14](backlog.md#14-the-webhook-queue-lock-and-a-hot-receiver) with a large backlog and several replicas on k3d. The p99 of waiting for the lock in a running webhook-service is not measured now.

**An attempt at a control repeat on 16 December.** A check of the counter of signed requests that the hot sink accepted before hanging was added to the scenario. While the repeated series was being prepared, free space on C: fell from about 7.49 to 7.01 GiB, a new webhook-service pod was refused a connection by PostgreSQL, and a scheduled backup started. The preparation was stopped before test subscriptions and payments were created; the original webhook-service address list was restored, the temporary resources were deleted, and the Argo CD synchronization was resumed. The backup `pg-daily-20261216030000` later finished successfully, and Argo CD returned to `Synced` / `Healthy`; about 6.85 GiB remained on C:. The control series was not run; the results of 15 December stand with the limitation given.

# Stage 7: the baseline before the changes

What the current code sustains before the stage 7 changes ([plan](stage-7.md)): steps without a hot merchant, and the CPU time per payment by process and by outcome. Every change of the stage is compared with these numbers. Measured on 23 Dec 2026, commit `9218db3`.

## In short

- **The baseline is 750 payments per second.** This is the highest rate at which the thresholds are met in 3 runs out of 3: p99 127 ms, no dropped iterations. At 1000 the thresholds are not met in any run. By the criterion of the stage the knee must move by at least one step, that is, 1000 must pass 3 out of 3.
- **The ceiling is 1040–1100 payments per second.** However much k6 tries to send, from 1250 to 2000, no more goes through: the laptop's processor is 97–99% busy.
- **A payment costs about 7 ms of processor time**, of which PostgreSQL takes 3.9 ms and Payments.Api 1.8 ms (at 750 per second). There are 6 commits per payment in the payments database, although there are three writing commands: the other half comes from `DISCARD ALL`, which Npgsql sends when a connection is taken from the pool again.
- **The asynchronous part does not fall behind** even at 2000: the outbox is no older than 1.1 s, the journal catches up within a second, and `/invariants` is ok in all runs.

## Test setup and method

| | |
|---|---|
| Matrix | three runs of 120 s, 30 s of background before each, a warm-up of 60 s, `--fresh`; the limiter is on, `FakeAntifraud` allows everything, the bank emulator has its default settings |
| Series | 500 and 750: `matrix-20261223-195101`; 1000–2000: `matrix-20261223-163603`; outcomes at 1000: `matrix-20261223-172606` |
| Conditions | k3d stopped, `payments-mongo` stopped, `synchronous_commit` on |
| CPU time per payment | the processor time of a process over the load window minus the background, divided by the number of payments that reached a final status; commits are from `pg_stat_database.xact_commit` |

**One series was discarded.** The first run of 500 and 750 (`matrix-20261223-183609`) went with a browser and chats open and with a Defender scan: unrelated processes took 0.69–3.07 of the 8 logical processors, and p99 reached 2053 ms. In the repeated series they took 0.23–0.38, and in the other two 0.19–0.60. After this Matrix counts unrelated processes itself and does not take into the medians a run where they exceed 0.7.

## Steps

Medians of three runs.

| Rate | Reached a final status, /s | Not sent | Response: p50 / p95 / p99, ms | PostgreSQL, ms | Payments.Api, ms | Ledger, ms | Commits | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 500 | 500 | 0% | 72 / 84 / 91 | 4.32 | 2.40 | 0.28 | 6.27 | 3 of 3 |
| **750** | **750** | **0%** | **83 / 107 / 127** | **3.87** | **1.78** | **0.14** | **6.10** | **3 of 3** |
| 1000 | 988 | 1.2% | 269 / 509 / 552 | 3.47 | 1.45 | 0.06 | 5.99 | 0 of 3 |
| 1250 | 1042 | 17% | 478 / 541 / 580 | 3.37 | 1.35 | 0.05 | 5.97 | 0 of 3 |
| 1500 | 1084 | 28% | 462 / 531 / 576 | 3.33 | 1.37 | 0.05 | 5.97 | 0 of 3 |
| 1750 | 1051 | 40% | 478 / 545 / 576 | 3.35 | 1.35 | 0.04 | 5.97 | 0 of 3 |
| 2000 | 1102 | 45% | 456 / 525 / 562 | 3.30 | 1.34 | 0.04 | 5.97 | 0 of 3 |

The laptop's processor is 89% busy already at 500, 98% at 750 and 97–99% above that.

- **The CPU time per payment can be compared only at one rate.** It falls with the load: 4.32 ms of PostgreSQL at 500 and 3.30 at 2000. The PostgreSQL spread between runs of one step is at most 3%, much smaller than the spread of p99.
- **Above 1000 the response time says nothing.** k6 holds at most 500 concurrent requests, and the queue does not grow further: the share of unsent requests does.
- **Where the processor goes at 1000 per second** (about 7.5 of the 8 logical processors): PostgreSQL 3.3–3.4, Payments.Api 1.4, the Docker virtual machine (Kafka, Redis, the dashboard) 1.2, k6 0.65, the bank emulator 0.3, `com.docker.backend` 0.17.

## Outcomes

Separate runs at 1000 per second where all payments end with one outcome, and a mix in the same series.

| Outcome | Reached a final status, /s | Not sent | Response: p50 / p95 / p99, ms | PostgreSQL, ms | Payments.Api, ms | Ledger, ms | Commits |
|---|---:|---:|---:|---:|---:|---:|---:|
| mix | 992 | 0.81% | 239 / 436 / 497 | 3.43 | 1.43 | 0.07 | 6.00 |
| `captured` | 994 | 0.63% | 219 / 378 / 434 | 3.47 | 1.43 | 0.07 | 6.04 |
| `declined` | 1000 | 0% | 76 / 96 / 112 | 2.67 | 1.50 | 0 | 4.12 |
| `voided` | 971 | 2.9% | 448 / 543 / 579 | 3.23 | 1.72 | 0 | 6.03 |

A check: the cost of the mix, added up from the costs of the outcomes by their shares, is 3.45 ms for PostgreSQL against the measured 3.43, 1.43 and 1.43 for Payments.Api, and 6.00 and 6.00 commits. A declined payment is cheaper by one status transition, which is 0.8 ms of PostgreSQL and two commits, and with it 1000 per second passes.

## What follows from this

- **We are limited by the processor, and PostgreSQL takes the most of it.** The direction of the stage is confirmed: lower the CPU time per payment in the database.
- **Batched inserts alone will not get to 1500.** They remove one of the three writing commands. An estimate, not a measurement: a saving of at most 1 ms out of about 7, and a ceiling of about 1250–1300.
- **Half of the commits can be removed by a setting.** `No Reset On Close=true` turns off `DISCARD ALL`. `DISCARD ALL` itself writes nothing to disk, so less processor time than commits will be saved. How much exactly will be shown by a separate experiment before batched inserts: otherwise the two gains would mix.
- **The response time "before and after" must be compared at 750, not at 1000.** At 1000 the baseline is already beyond the knee, and a p50 of 239 to 269 ms is the queue, not the cost of processing.

## Limitations

- The three series were taken at different times of one day; the 750 and 1000 steps are in different series.
- In the series of 500 and 750 Task Manager was open (0.06–0.11 of a logical processor).
- At 1750 and 2000 k6 got 74–181 refused connections per run (at most 0.14% of the requests), all in the first second of the load.
- The number of commands was not recorded: `pg_stat_statements` requires `shared_preload_libraries` and a PostgreSQL restart. The database's commit counter is used instead.

## How to reproduce

Close the browser, the chats and Task Manager; stop k3d.

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 500,750 --repeats 3
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250,1500,1750,2000 --repeats 3
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000 --outcomes mix,captured,declined,voided --repeats 3
docker start payments-mongo
```

# Stage 7: the experiment with `No Reset On Close`

Npgsql sends `DISCARD ALL` when a connection is taken from the pool again, and this is half of a payment's commits ([the baseline](#stage-7-the-baseline-before-the-changes)). The question of the experiment: how much giving up the reset saves and whether 1000 payments per second pass with it. Measured on 24 Dec 2026.

## In short

- **PostgreSQL spends 9–11% less processor time per payment**, and there are half as many commits: 3 instead of 6. The gain is visible in every run, and the ranges do not overlap.
- **At 750 per second the response is faster:** p99 114 ms against 128.
- **1000 per second passed in 2 of 3 runs.** Without the setting, in none. By the criterion of the stage (3 out of 3) the new step is not reached.

## Method

Two series in a row, at night, on one build: `--fresh --rates 750,1000 --repeats 3` with the connection reset (`matrix-20261224-022245`) and with `No Reset On Close=true` (`matrix-20261224-024319`). The setting was changed only for Payments.Api. The rest is as in the baseline. Commit `9218db3` and an uncommitted Matrix parameter, which was then called `--no-reset-on-close` and is now `--reset-on-close off`.

## Results

Medians of three runs: without the setting → with the setting.

| Rate | PostgreSQL, ms per payment | Payments.Api, ms per payment | Commits per payment | p50, ms | p99, ms | Not sent | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---|
| 750 | 3.93 → 3.57 | 1.77 → 1.76 | 6.10 → 3.06 | 84 → 79 | 128 → 114 | 0 → 0% | 3 of 3 → 3 of 3 |
| 1000 | 3.49 → 3.11 | 1.46 → 1.42 | 5.99 → 3.01 | 278 → 111 | 508 → 243 | 0.76 → 0.07% | 0 of 3 → 2 of 3 |

1000 per second by run:

| Run | PostgreSQL, ms: without / with | p99, ms: without / with | Not sent: without / with | Unrelated processes: without / with | Thresholds: without / with |
|---|---:|---:|---:|---:|---|
| a | 3.50 / 3.15 | 532 / 173 | 0.88 / 0% | 0.35 / 0.21 | no / yes |
| b | 3.45 / 3.11 | 508 / 243 | 0.76 / 0.07% | 0.34 / 0.33 | no / yes |
| c | 3.49 / 3.11 | 506 / 714 | 0.72 / 1.6% | 0.31 / 0.62 | no / no |

`/invariants` is ok in all 12 runs, and the journal catches up within a second. The series without the setting repeated the baseline: PostgreSQL 3.93 and 3.49 ms against 3.87 and 3.47.

## What happened in run c

- **These are separate dips, not a constant overload.** The CPU time per payment is the same as in a and b. But in 17 seconds out of 120 k6 had 300 or more virtual users busy: seconds 1–2, 62–65, 74–84, 95–97 and 119–120. In a and b there are no such seconds, and without the setting there are 44–67 of them per run.
- **In the dips the whole platform slowed down, not the database.** 7 times Payments.Api did not get a response from Redis within 100 ms, and at seconds 75–77 4 requests to the bank did not fit into 300 ms.
- **The likely cause is unrelated processes.** They took 0.62 of a logical processor against 0.21 and 0.33 in a and b: Defender took twice as much, `claude.exe` and `svchost.exe` noticeably more, and `GitHubDesktop.exe` and `git.exe` appeared. With the processors 99% busy there is no reserve for this. It cannot be proven: Matrix writes averages by process for a run, not by second.
- **The run is counted as a failure.** It did not cross the threshold of 0.7, and the threshold must not be changed after the result is known.

## What follows from this

- **The gain of the setting is proven by the CPU time per payment**, which does not depend on run c.
- **1000 per second is at the very edge.** The processor is 99% busy even in the successful runs. For the step to pass with confidence, the next saving is needed: batched inserts.
- **The setting is on permanently** (24 Dec 2026, Roman's decision). `AdvisoryLeaderLock` now releases the lock itself; it used to rely on `DISCARD ALL` ([plan, task 2a](stage-7.md#tasks)). The cluster has its own connection string (`deploy/k8s/payments-api.yaml`), and the setting is not there yet.

## Limitations

- The series went one after the other, not interleaved. A drift of the test setup over 40 minutes is not excluded, but the series without the setting matched the baseline taken several hours before it.
- Task Manager was running during both series (0.05–0.12 of a logical processor).

## How to reproduce

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 750,1000 --repeats 3 --reset-on-close on
dotnet run --project load\Matrix -c Release -- --fresh --rates 750,1000 --repeats 3 --reset-on-close off
docker start payments-mongo
```

# Stage 7: the reference point for batched inserts

A rerun of 750 and 1000 on code where `No Reset On Close=true` is on permanently. The questions: is the saving confirmed, and do 1000 payments per second pass 3 out of 3. Measured on 24 Dec 2026, 12:58–13:19, report `matrix-20261224-125842`, commit `9218db3` and uncommitted changes.

## In short

- **The saving is confirmed:** at 1000 per second PostgreSQL spends 3.06–3.10 ms per payment, as in the [experiment](#stage-7-the-experiment-with-no-reset-on-close) (3.11–3.15); without the setting it was 3.45–3.50.
- **1000 again passed 2 times out of 3.** In run b one threshold was violated: p95 264 ms with a limit of 200. In the successful runs p95 is 192 and 195 ms, almost without a margin.
- **Two of three runs at 750 are invalid:** unrelated processes took more than 0.7 of a logical processor.
- **The reference point is this series and the experiment together:** 4 valid runs at 750 and 6 at 1000.

## Results

| Run | PostgreSQL, ms | Payments.Api, ms | p50 / p95 / p99, ms | Not sent | Unrelated processes | Result |
|---|---:|---:|---:|---:|---:|---|
| 750a | 3.41 | 1.66 | 82 / 108 / 134 | 0% | 0.88 | invalid |
| 750b | 3.49 | 1.71 | 79 / 99 / 115 | 0% | 0.50 | thresholds passed |
| 750c | 3.35 | 1.62 | 83 / 112 / 136 | 0% | 0.96 | invalid |
| 1000a | 3.10 | 1.41 | 100 / 192 / 262 | 0.12% | 0.41 | thresholds passed |
| 1000b | 3.06 | 1.40 | 107 / 264 / 332 | 0.43% | 0.59 | p95 above 200 ms |
| 1000c | 3.10 | 1.42 | 99 / 195 / 307 | 0.31% | 0.44 | thresholds passed |

There are 3.01–3.06 commits per payment, and `/invariants` is ok in all runs.

## What interfered

- **750a:** `svchost.exe` took 0.33 of a logical processor; `MoUsoCoreWorker.exe` (Windows Update) and Zoom are noticeable.
- **750c:** Defender (`MsMpEng.exe`) took 0.64 against the usual 0.06.
- **1000b:** the slowdowns came in short stretches, at seconds 35–38, 95–99 and 108–115. Windows Update was running again in this run (`MoUsoCoreWorker.exe` 0.07, `svchost.exe` 0.12 against 0.03–0.05 in a and c). It is probably the cause, but this cannot be proven: Matrix writes processes as averages for a run.

## The reference point

Both series with `No Reset On Close=true`, valid runs only. One thing changed between the series: the leader lock is released explicitly, which does not affect the path of a payment.

| Rate | Runs | PostgreSQL, ms | Commits | p99, ms | Thresholds |
|---|---:|---:|---:|---:|---|
| 750 | 4 | 3.49–3.58 | 3.06 | 113–115 | 4 of 4 |
| 1000 | 6 | 3.06–3.15 | 3.01–3.02 | 173–714 | 4 of 6 |

- **The 1000 step is not reached:** the criterion is 3 out of 3 in one series, and both series gave 2 out of 3. Both failures fell on the runs where unrelated processes took the most of all six: 0.59 and 0.62 against 0.21–0.44.
- **Compare batched inserts with batching off on the same day, in two series in a row.** This reference point is needed as a control: the series without batching must repeat it.

# Stage 7: batched inserts

Payments.Api writes the payments that arrived within 2 ms with one `INSERT` ([plan, task 3](stage-7.md#tasks)). The questions: how much this saves, what it costs in latency, and whether 1000 payments per second pass 3 out of 3. Measured in the night before 25 Dec 2026.

## In short

- **At 1000 payments/s the thresholds are met:** in a separate series 3 runs out of 3 passed, p95 125–130 ms with a limit of 200, p99 152–157, and not a single request was dropped.
- **PostgreSQL spends 9% less processor time per payment at 750 and 12% less at 1000.** The ranges do not overlap at either rate.
- **There are 2.2 commits per payment instead of 3.** A batch at 1000 per second has 6–7 payments on average, at 750 about four.
- **The cost is latency at 750:** p50 rose by 1.3 ms and p99 by 12%. At 1000 the responses became faster.

## Method

Commit `a262d0f` and the uncommitted changes of task 3. Three series with `--fresh --repeats 3`:

| Series | Time | Rate | Batched insert |
|---|---|---|---|
| `matrix-20261225-010147` | 01:02–01:22 | 750, 1000 | off |
| `matrix-20261225-012223` | 01:22–01:42 | 750, 1000 | on |
| `matrix-20261225-014647` | 01:46–01:57 | 1000 | on |

The first two are the "before and after" pair. The third was run because in the second one run at 1000 turned out invalid. The condition was written down before the start: the step is reached if all three runs are valid and passed the thresholds. The Claude application was closed for the time of the third series.

## Before and after

Medians of the valid runs of the first two series: without batching → with batching.

| Rate | Valid runs | PostgreSQL, ms per payment | Payments.Api, ms per payment | Commits per payment | p50, ms | p99, ms | Thresholds |
|---|---|---:|---:|---:|---:|---:|---|
| 750 | 2 → 2 | 3.45 → 3.14 | 1.75 → 1.71 | 3.06 → 2.32 | 80.6 → 81.9 | 125 → 140 | 2 of 2 → 2 of 2 |
| 1000 | 3 → 2 | 3.07 → 2.70 | 1.46 → 1.35 | 3.01 → 2.15 | 113 → 105 | 328 → 218 | 1 of 3 → 2 of 2 |

All runs at 1000 per second:

| Series and run | PostgreSQL, ms | p50 / p95 / p99, ms | Not sent | Unrelated processes | Result |
|---|---:|---:|---:|---:|---|
| without batching, a | 2.99 | 298 / 546 / 628 | 2.1% | 0.59 | thresholds not passed |
| without batching, b | 3.10 | 113 / 212 / 328 | 0.22% | 0.36 | p95 above 200 ms |
| without batching, c | 3.07 | 103 / 170 / 215 | 0.02% | 0.37 | thresholds passed |
| with batching, a | 2.71 | 96 / 145 / 183 | 0% | 0.47 | thresholds passed |
| with batching, b | 2.65 | 110 / 272 / 388 | 1.2% | 0.88 | invalid |
| with batching, c | 2.69 | 114 / 191 / 254 | 0.17% | 0.69 | thresholds passed |
| separate series, a | 2.71 | 93 / 130 / 157 | 0% | 0.35 | thresholds passed |
| separate series, b | 2.69 | 91 / 125 / 152 | 0% | 0.37 | thresholds passed |
| separate series, c | 2.69 | 90 / 128 / 157 | 0% | 0.35 | thresholds passed |

`/invariants` is ok in all 15 runs, and the journal catches up within a second. The series without batching repeated the [reference point](#stage-7-the-reference-point-for-batched-inserts): PostgreSQL 3.45 and 2.99–3.10 ms against 3.49–3.58 and 3.06–3.15.

## Why a batch is larger than expected

k6 sends requests evenly, and at 1000 per second about three payments fall into a window of 2 ms. But there is one writer: while the database runs one insert, the next one accumulates. The batch size is calculated from the commits: of 3.01 per payment 2.15–2.18 are left, so an insert accounts for about 0.14–0.17. There is no direct measurement in these series: the column "Платежей в одном INSERT" (payments in one INSERT) appeared in the Matrix report after them.

## What interfered

- **The Claude application.** In all three invalid runs `claude.exe` took the most of all unrelated processes: 0.30–0.44 of a logical processor against the usual 0.01. Without it, in the third series unrelated processes stayed at 0.35–0.37, and the runs almost coincided.
- **Task Manager** took 0.10–0.14 in every run of the first two series and stayed open in the third (0.11 in run a).

## Cold start

At the start of the second series' warm-up the bank calls did not fit into 300 ms, the circuit breaker opened, and 3597 payments out of 43,679 got 202. Recovery finished them all: 3489, which the bank did not know about, became `voided`, and the rest `captured` and `declined`. It was the same in the series `matrix-20261224-125842` before batched inserts (3756 responses of 202), only there these payments became `declined`. This did not get into the measured runs. It is also the first check on the laptop of canceling payments unknown to the bank: not one went to manual review.

## Limitations

- **The third series had no 750 step between runs**, and there were fewer unrelated processes. So its latency cannot be compared with the series without batching; only the pair proves the saving.
- **There are two valid runs each at 750**, and p99 with batching in them is 114 and 165 ms: a rise of 12% is within the spread.
- The series went one after the other, not interleaved.

## How to reproduce

Close the Claude application (in the tray too), Task Manager and the browser; pause Windows updates.

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 750,1000 --repeats 3 --insert-batching off
dotnet run --project load\Matrix -c Release -- --fresh --rates 750,1000 --repeats 3 --insert-batching on
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000 --repeats 3 --insert-batching on
docker start payments-mongo
```

# Stage 7: the experiment with `synchronous_commit` for `authorized`

The transition to `authorized` does not have to wait for the write to disk: the setting `PaymentStore:AsyncAuthorizedCommit` ([plan, task 4](stage-7.md#tasks)). The questions: how much this saves and what we pay when PostgreSQL crashes. The series without the setting also checks whether the fixes to batched inserts after the review slowed payment intake down. Measured on 25 Dec 2026.

## In short

- **There are 28–29% fewer disk writes per payment,** but this saves almost no PostgreSQL processor time: 2.68 ms per payment instead of 2.74 at 1000 per second (−2%).
- **At 1000 per second the gain cannot be told from the spread between series.** The night series without the setting showed the same numbers as the series with it.
- **At 1250 p50 is 11% lower, but the step is not reached either with the setting or without it:** 0 out of 3 in both series, p95 above 200 ms.
- **The cost:** after a PostgreSQL crash a payment may go back from `authorized` to `created`. Acknowledged inserts, `captured` and `voided` are not lost.
- **There is no noticeable slowdown from the fixes after the review:** without the setting PostgreSQL spends 1–2% more per payment than at night, which is within the spread.

## Method

Commit `5f1cf5a`, two series in a row, `--fresh --rates 1000,1250 --repeats 3`:

| Series | Time | `authorized` |
|---|---|---|
| `matrix-20261225-174816` | 17:48–18:09 | waits for the disk |
| `matrix-20261225-180913` | 18:09–18:29 | does not wait |

The condition for turning it on was proposed before the series: at 1000 PostgreSQL spends less processor time per payment or p50 is lower, the ranges of the runs do not overlap, and p99 is no worse.

## Before and after

Medians of the valid runs: waits → does not wait.

| Rate | Valid runs | WAL writes per payment | PostgreSQL, ms per payment | Commits per payment | p50, ms | p95, ms | p99, ms | Thresholds |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1000 | 2 → 3 | 1.30 → 0.92 | 2.74 → 2.68 | 2.17 → 2.18 | 94.3 → 92.7 | 141 → 130 | 183 → 154 | 2 of 2 → 3 of 3 |
| 1250 | 3 → 3 | 0.95 → 0.68 | 2.41 → 2.38 | 2.06 → 2.08 | 151 → 135 | 287 → 218 | 344 → 275 | 0 of 3 → 0 of 3 |

All runs at 1000 per second and next to them the night series with batched inserts, before the fixes after the review and without this setting:

| Series and run | PostgreSQL, ms | p50 / p95 / p99, ms | Not sent | Unrelated processes | Result |
|---|---:|---:|---:|---:|---|
| waits, a | 2.74 | 93 / 133 / 163 | 0% | 0.38 | thresholds passed |
| waits, b | 2.74 | 95 / 150 / 203 | 0.06% | 0.49 | thresholds passed |
| waits, c | 2.67 | 100 / 466 / 780 | 2.4% | 0.77 | invalid |
| does not wait, a | 2.71 | 93 / 130 / 154 | 0% | 0.35 | thresholds passed |
| does not wait, b | 2.68 | 93 / 130 / 157 | 0% | 0.47 | thresholds passed |
| does not wait, c | 2.68 | 91 / 125 / 148 | 0% | 0.37 | thresholds passed |
| night, waits, a | 2.71 | 93 / 130 / 157 | 0% | 0.35 | thresholds passed |
| night, waits, b | 2.69 | 91 / 125 / 152 | 0% | 0.37 | thresholds passed |
| night, waits, c | 2.69 | 90 / 128 / 157 | 0% | 0.35 | thresholds passed |

Runs at 1250 per second:

| Series and run | PostgreSQL, ms | p50 / p95 / p99, ms | Not sent |
|---|---:|---:|---:|
| waits, a | 2.41 | 160 / 287 / 344 | 0.47% |
| waits, b | 2.40 | 151 / 289 / 362 | 0.37% |
| waits, c | 2.42 | 141 / 220 / 272 | 0.15% |
| does not wait, a | 2.40 | 135 / 227 / 275 | 0.13% |
| does not wait, b | 2.38 | 129 / 218 / 278 | 0.22% |
| does not wait, c | 2.37 | 136 / 216 / 267 | 0.13% |

`/invariants` is ok in all 12 runs, and the journal catches up within a second.

## How to read the result

**Formally the condition is met:** at 1000 the ranges do not overlap either by processor time (2.68–2.71 against 2.74 ms) or by p50 (90.9–92.8 against 93.4–95.1 ms), and p99 is no worse. But the condition was weak: it did not require comparing the gain with the spread between series. The spread is of the same size. The night series without the setting gave 2.69–2.71 ms, p50 90–93 and p99 152–157, that is, the same numbers as the series with the setting. Besides, the series without the setting has only two valid runs.

**Why there is almost no gain.** The setting removes the wait for the disk but not the command itself: the number of commits stayed the same. The bottleneck of the test setup is the processor, which is 97–99% busy: while one payment waits for the disk, the processor works on others. Batched inserts removed 0.86 of a commit per payment together with the commands and saved 12% of PostgreSQL processor time; this setting did not remove any.

**The fixes after the review.** Both series run on code with the fixes. Without the setting PostgreSQL spends 2.74 ms per payment against 2.69–2.71 at night, p50 is 93–95 ms against 90–93, and Payments.Api is 1.35–1.40 ms against 1.36–1.39. A difference of 1–2% is no larger than the spread between series. These series can neither confirm nor exclude a slowdown of this size, but both sustain the 1000 step.

## What happens when PostgreSQL crashes

The reproducible check is the `AuthorizedCommitTests` tests: they pause WAL writing and crash a real PostgreSQL. The transition to `authorized` is lost every time, and recovery takes the payment to a final status without authorizing it with the bank again. `captured` and `voided` written after it remain.

Below are preliminary observations in the cloud, 25 Dec 2026, the code of commit `4e95e2e`. They do not serve as proof.

- **A crash stop under load.** An isolated PostgreSQL 16.16, 32 threads insert and capture payments, after 3 s `pg_ctl stop -m immediate`, five stops each with the setting and without it. With the setting 8 of the 154 payments waiting in `authorized` went back to `created`; without it, none of 149. Acknowledged inserts and `captured` were never lost: more than 17,000 in each half. The program of the experiment did not go into the repository. The experiment says nothing about losses on a power failure.
- **Two short series** on Linux, with Matrix adapted for it: `--fresh --rates 300,600 --repeats 1 --duration 40`. At 600 per second there are 1.78 WAL writes per payment instead of 2.52, with no gain in processor time or p50.

## What interfered

- **Chrome** woke up in run 1000c of the first series: 0.18 of a logical processor. Unrelated processes took 0.77 with a threshold of 0.7, and the run is invalid.
- **Task Manager** was open in both series: 0.09–0.11 in every run.

## Limitations

- The series went one after the other, not interleaved, and the series with the setting was always second. The difference at 1250 may be a consequence of the order; there are no other series at 1250 with batched inserts.
- The night series had no 1250 step between runs and ran on the code before the fixes after the review.
- The conclusion holds for a test setup limited by the processor. Where the bottleneck is the disk, 28–29% fewer writes may mean more.

## How to reproduce

Close the Claude application (in the tray too), Task Manager and the browser; pause Windows updates.

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --async-authorized off
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --async-authorized on
docker start payments-mongo
```

# Stage 7: writing transitions in batches

Payments.Api writes the transitions to `authorized` and to `captured` in batches: one command takes all the payments that accumulated while the previous one was running ([plan, task 5](stage-7.md#tasks)). The questions: how much this saves, what it costs in latency, and whether 1250 payments per second pass 3 out of 3. Measured on 25 Dec 2026.

## In short

- **At 1250 payments/s the thresholds are met:** 3 runs out of 3, p95 106–113 ms with a limit of 200, p99 121–130, and all requests were sent. Without batches it is 0 out of 3, as in all previous series at 1250.
- **PostgreSQL spends less processor time per payment:** 27% less at 1000 per second and 34% less at 1250. Together with Payments.Api at 1000 it is 3.35 ms instead of 4.04 (−17%), and the ranges do not overlap.
- **The response is faster:** at 1000 per second p50 is 84 ms instead of 101 and p99 112 instead of 206.
- **The whole laptop spends almost as much per payment:** 7.25 ms instead of 7.36. Most of the saving was taken by Docker, where Kafka and Redis run ([why](#where-the-saved-processor-time-went)).
- **The setting is on** (25 Dec 2026, Roman's decision): the condition written down before the series is met.

## Method

Commit `ef95ec2` and the code of task 5, which after the series went into `81f2c25`. Two series in a row, `--fresh --rates 1000,1250 --repeats 3`:

| Series | Time | Transitions |
|---|---|---|
| `matrix-20261225-223400` | 22:34–22:55 | one at a time |
| `matrix-20261225-225522` | 22:55–23:15 | in batches |

The other settings are the same: batched inserts and `No Reset On Close` are on, and `authorized` waits for the disk. All 12 runs are valid.

## Before and after

Medians of three runs: one at a time → in batches.

| Rate | PostgreSQL, ms per payment | Payments.Api, ms per payment | Commits per payment | p50, ms | p95, ms | p99, ms | Not sent | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 1000 | 2.69 → 1.96 | 1.38 → 1.38 | 2.15 → 0.97 | 101 → 84 | 157 → 100 | 206 → 112 | 0.02 → 0% | 3 of 3 → 3 of 3 |
| 1250 | 2.40 → 1.58 | 1.15 → 1.16 | 2.04 → 0.74 | 182 → 88 | 387 → 107 | 505 → 121 | 1.7 → 0% | 0 of 3 → 3 of 3 |

One command of the transition to `captured` has on average 3.8 payments at 1000 per second and 5.0 at 1250.

The condition for turning it on from the [plan](stage-7.md#tasks), for 1000 per second:

| What | Condition | One at a time → in batches |
|---|---|---|
| PostgreSQL and Payments.Api, ms per payment | lower by at least 0.3, the ranges do not overlap | 4.04 → 3.35; ranges 4.01–4.07 and 3.32–3.39 |
| p50 | growth of at most 5 ms | 101 → 84 ms |
| p99 | growth of at most 30%, below 500 ms | 206 → 112 ms |
| Share of HOT updates | lower by at most 1 point | 96.5 → 97.3% |
| `/invariants` | ok in all runs | ok in all 12 |

All runs:

| Series and run | PostgreSQL and Payments.Api, ms | p50 / p95 / p99, ms | HOT | Not sent | Unrelated processes | Thresholds |
|---|---:|---:|---:|---:|---:|---|
| one at a time, 1000a | 4.04 | 104 / 168 / 210 | 96.5% | 0.02% | 0.44 | passed |
| one at a time, 1000b | 4.07 | 101 / 157 / 206 | 95.8% | 0.08% | 0.37 | passed |
| one at a time, 1000c | 4.01 | 97 / 154 / 200 | 97.9% | 0% | 0.62 | passed |
| in batches, 1000a | 3.39 | 84 / 100 / 112 | 97.6% | 0% | 0.37 | passed |
| in batches, 1000b | 3.32 | 85 / 103 / 116 | 97.3% | 0% | 0.39 | passed |
| in batches, 1000c | 3.35 | 84 / 100 / 111 | 97.2% | 0% | 0.36 | passed |
| one at a time, 1250a | 3.49 | 288 / 491 / 558 | 92.4% | 4.3% | 0.61 | not passed |
| one at a time, 1250b | 3.59 | 182 / 387 / 505 | 91.2% | 1.7% | 0.57 | not passed |
| one at a time, 1250c | 3.55 | 149 / 278 / 352 | 93.7% | 0.44% | 0.40 | p95 above 200 ms |
| in batches, 1250a | 2.76 | 88 / 107 / 121 | 95.9% | 0% | 0.33 | passed |
| in batches, 1250b | 2.76 | 87 / 106 / 121 | 95.8% | 0% | 0.28 | passed |
| in batches, 1250c | 2.64 | 90 / 113 / 130 | 96.1% | 0% | 0.63 | passed |

## How to read the result

**The saving is on commands, not on the disk.** At 1000 per second there are almost as many WAL writes per payment, 0.98 instead of 1.01: commits that arrived at the same time shared one write before too. But four payments in a batch are one command per transition instead of four.

**The order of the series does not explain the difference.** The series with batches went second. But the series without them repeated the earlier ones with the same settings: PostgreSQL and Payments.Api 4.04 ms against 4.05–4.12. And the latency with batches is lower than in any of the 13 valid runs at 1000 with batched inserts but without batched transitions: the best p50 and p99 among those are 90 and 148 ms, while the worst with batches are 85 and 116.

## Where the saved processor time went

Processor time per payment, medians, ms. Docker is `vmmemWSL` and `com.docker.backend`; the laptop is all processes including k6 and unrelated ones:

| Rate | PostgreSQL | Docker | The whole laptop | Ledger commits per payment |
|---|---:|---:|---:|---:|
| 1000 | 2.69 → 1.96 | 1.82 → 2.33 | 7.36 → 7.25 | 0.111 → 0.160 |
| 1250 | 2.40 → 1.58 | 1.23 → 1.80 | 6.07 → 5.98 | 0.075 → 0.114 |

**The likely cause is small relay batches.** The relay does not wait for more to accumulate in the outbox: it finishes a pass and starts the next one at once. The freer the processor, the shorter the passes and the fewer events in each, and the more Kafka requests per payment. Indirectly this shows in the Ledger: its batch shrank from nine payments to six. **The [experiment of 26 Dec 2026](#stage-7-the-experiment-with-a-relay-pause) did not confirm this:** with a pause there are half as many passes, but Docker spends only 7–10% less.

**It was like this before too.** In the series of 24 and 25 Dec 2026 without batched transitions Docker spent 2.4–2.8 ms per payment at 750 per second, 1.3–1.9 at 1000 and 1.1–1.3 at 1250. Two conclusions follow:
- **A processor that is 97–99% busy does not mean that the platform is at its limit:** at 750 per second it is just as busy. The limit shows in latency and dropped requests.
- **Docker is now more expensive than PostgreSQL,** and it may be possible to get part of this back. The relay has a pause after every batch, `Outbox:BusyDelayMs`, now 0. With it the batches would be larger and the journal would lag by about its length. The experiment showed that under load it gives almost nothing.

## The cost

There is one writer for each transition per instance. If its database connection stops responding without being closed, the transitions of all payments of this instance wait for the command timeout, 30 s, not just one payment. Payments are not lost: the writer retries the command, and recovery finishes those older than 30 s. Batched inserts have the same property ([limitations](limitations.md)).

## What interfered

- **A cold start** of the series without batches. At the start of the warm-up 239 bank calls did not fit into 300 ms, the circuit breaker opened, and recovery had to finish 4812 payments: 4768 became `voided`, 43 `captured`, one `declined`. The runs started later, and not a single payment went through recovery in them. The series with batches had nothing like this.
- **Task Manager** was open in both series: 0.07–0.17 of a logical processor.
- **Windows Update** (`TiWorker.exe`, 0.13) fell on run 1000c without batches. By latency it is still the best of the three.

## Limitations

- The series went one after the other, not interleaved.
- Kafka and Redis inside Docker cannot be separated, and Matrix does not measure the relay batch. So the cause of Docker's growth is an assumption, not a measurement.
- The new knee was not found: 1250 is the top step of these series. The [final series](#stage-7-the-final-series) went up to 2000 and did not find it either.
- In the cluster the setting will be turned on with the next release: it is taken from the same `appsettings.json`. It was not measured there.

## How to reproduce

Close the Claude application (in the tray too), Task Manager and the browser; pause Windows updates.

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --transition-batching off
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --transition-batching on
docker start payments-mongo
```

# Stage 7: the experiment with a relay pause

The relay takes everything that has accumulated in the outbox, sends it to Kafka and starts the next pass at once. The question of the experiment: does a payment become cheaper if the relay waits 20 ms after every batch ([plan, task 5a](stage-7.md#tasks)). Measured on 26 Dec 2026.

## In short

- **The pause is not turned on:** the condition written down before the series is not met. At 1250 payments per second the whole platform spends 5.54 ms per payment instead of 5.69, 0.15 less with a threshold of 0.3. At 1500 there is no difference: 4.72 and 4.73 ms.
- **At 1500 payments/s the thresholds are met without any pause:** 3 runs out of 3, p95 123–143 ms with a limit of 200, p99 148–243 with a limit of 500. This is the desired goal of the stage; the baseline was 750.
- **It is mostly not the relay that takes Docker's processor time.** With the pause it makes about half as many passes, but Docker spends only 7–10% less.

## Method

Commit `b6be68a`. Two series in a row, `--fresh --rates 1250,1500 --repeats 3`:

| Series | Time | Relay pause |
|---|---|---|
| `matrix-20261226-005923` | 00:59–01:20 | no |
| `matrix-20261226-012014` | 01:20–01:40 | 20 ms (`Outbox:BusyDelayMs`) |

The other settings are from `appsettings.json`: batched inserts, batched transitions and `No Reset On Close` are on, and all commands wait for the disk.

Two runs at 1250 are invalid, one in each series: unrelated processes took 0.73 and 0.85 of a logical processor with a threshold of 0.7. So the medians at 1250 are over two runs.

## Before and after

Medians of the valid runs: without the pause → with the pause.

| Rate | The whole test setup, ms per payment | Docker, ms per payment | PostgreSQL and Payments.Api, ms per payment | p50, ms | p95, ms | p99, ms | Journal delay p50, ms | Journal delay p99, ms | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1250 | 5.69 → 5.54 | 1.86 → 1.67 | 2.74 → 2.77 | 89 → 87 | 109 → 112 | 124 → 132 | 152 → 170 | 300 → 330 | 2 of 2 → 2 of 2 |
| 1500 | 4.73 → 4.72 | 1.48 → 1.37 | 2.27 → 2.34 | 95 → 90 | 125 → 118 | 152 → 139 | 175 → 182 | 346 → 376 | 3 of 3 → 3 of 3 |

The condition for turning it on from the [plan](stage-7.md#tasks):

| What | Condition | Without the pause → with the pause | Met |
|---|---|---|---|
| Gain: the whole test setup at 1250 | lower by at least 0.3 ms, the ranges do not overlap | 5.69 → 5.54; ranges 5.68–5.70 and 5.43–5.64 | no |
| Or gain: the 1500 step | 3 of 3 with the pause, at most one without it | 3 of 3 → 3 of 3 | no |
| Cost: p50 at 1250 | growth of at most 5 ms | 89 → 87 ms | yes |
| Cost: p99 at 1250 | growth of at most 30%, below 500 ms | 124 → 132 ms | yes |
| Cost: p99 of the journal delay at 1250 | above the worst run without the pause by at most 50 ms | the worst is 326, with the pause 330 ms | yes |
| `/invariants` | ok in all runs | ok in all 12 | yes |

The invalid runs do not change the conclusion. With them the median at 1250 is 5.68 → 5.43 ms, which is still short of the threshold, and the ranges overlap.

All runs:

| Series and run | The whole test setup, ms | Docker, ms | p50 / p95 / p99, ms | Journal delay p50 / p99, ms | Not sent | Unrelated processes | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---|
| without the pause, 1250a (invalid) | 5.39 | 1.72 | 92 / 126 / 161 | 167 / 420 | 0.04% | 0.73 | passed |
| without the pause, 1250b | 5.68 | 1.86 | 89 / 110 / 126 | 154 / 326 | 0% | 0.35 | passed |
| without the pause, 1250c | 5.70 | 1.86 | 89 / 108 / 123 | 151 / 275 | 0% | 0.36 | passed |
| with the pause, 1250a | 5.64 | 1.74 | 85 / 104 / 119 | 162 / 292 | 0% | 0.40 | passed |
| with the pause, 1250b (invalid) | 5.30 | 1.57 | 91 / 161 / 237 | 189 / 854 | 0.2% | 0.85 | passed |
| with the pause, 1250c | 5.43 | 1.61 | 89 / 120 / 145 | 179 / 368 | 0.02% | 0.64 | passed |
| without the pause, 1500a | 4.73 | 1.48 | 95 / 125 / 152 | 175 / 346 | 0.02% | 0.39 | passed |
| without the pause, 1500b | 4.77 | 1.48 | 94 / 123 / 148 | 170 / 325 | 0.01% | 0.35 | passed |
| without the pause, 1500c | 4.61 | 1.45 | 98 / 143 / 243 | 186 / 726 | 0.36% | 0.59 | passed |
| with the pause, 1500a | 4.72 | 1.37 | 90 / 116 / 138 | 182 / 333 | 0.01% | 0.37 | passed |
| with the pause, 1500b | 4.65 | 1.32 | 91 / 120 / 142 | 189 / 427 | 0% | 0.51 | passed |
| with the pause, 1500c | 4.74 | 1.38 | 90 / 118 / 139 | 181 / 376 | 0.05% | 0.39 | passed |

## Why the gain is small

**The estimate in the plan was wrong.** By the number of commits it came out that the relay sends 110 batches per second of 11 payments each. The average length of the outbox says otherwise. A row stays in it for about one and a half passes: it waits for the next pass to start, and then it is sent and deleted.

| Rate 1250 | Rows in the outbox on average | A row stays in the outbox, ms | Relay passes per second | Payments per pass |
|---|---:|---:|---:|---:|
| without the pause | 66 | 53 | about 28 | about 44 |
| with the pause | 90 | 72 | about 15 | about 85 |

The batches were large without the pause too, and there is almost no point in making them larger.

**Docker CPU time per payment fell by 0.19 ms.** The check in the cloud saved as much, but there it was half of Kafka's processor time, while on the laptop it is a tenth of Docker's. Matrix does not see where the rest goes: Kafka, Redis, the dashboard and the virtual machine itself are one process for it.

## The 1500 step

It is reached with the settings that are on anyway. At this rate a payment takes less total CPU time than at 1250: 4.73 ms instead of 5.69. The batches are larger, 9.4 payments in one `INSERT` instead of 6.7.

The journal keeps up: the lag of all partitions together stays at about 200–230 messages, and a second after the load it is gone. The exception is the end of run 1500c. There the outbox and the lag grew for a short time, and k6 did not send 0.36% of the requests with 1% allowed.

In the stage 3 matrix the same step never passed: p99 was 369–387 ms.

## What interfered

- **Task Manager** was open in both series: 0.10–0.25 of a logical processor.
- **Telegram** took 0.29 in run 1250b with the pause and 0.14 in 1250c.

## Limitations

- The series went one after the other, not interleaved.
- The number of relay passes is calculated from the length of the outbox, measured once a second. The metric `payments.outbox.batch.size` records the exact number, but it is only in the dashboard.
- The new knee was not found: 1500 is the top step of these series. The [final series](#stage-7-the-final-series) went up to 2000 and did not find it either.

## How to reproduce

Close the Claude application (in the tray too), Task Manager, the browser and the messengers.

```powershell
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3 --relay-pause 0
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3 --relay-pause 20
docker start payments-mongo
```

# Stage 7: parallel Ledger writers

A Ledger instance used to write its partitions in turn, and one that fell behind held up the others ([stage 3, step 7](#step-7-a-hot-partition-and-one-writer)). Now every partition has its own writer ([plan, task 6](stage-7.md#tasks)). The series on the laptop and the check in the cloud were on 26 Dec 2026.

## In short

- **A slow partition does not hold up its neighbors.** One partition gets 90% of the payments, and the Ledger deliberately writes them one at a time. The other partitions used to lag by up to 1399 messages; now it is 7 at most.
- **The slow partition itself is written 2.7 times faster:** 784 payments per second instead of 295. The whole journal catches up in 82 s instead of 263.
- **A payment gets into the journal almost twice as fast, and total CPU time per payment does not grow.** At 1250 per second the median delay is 80 ms instead of 152, at 1500 it is 92 instead of 175. The whole platform spends 5.51 and 4.63 ms of processor time per payment; it used to be 5.69 and 4.73.
- **The acceptance condition is met with one reservation:** at 1250 two of three runs are valid.
- **Failures were checked under load in the cloud.** After each one the journal has exactly as many payments as were sent, and the committed offsets never went back.

## The series on the laptop

| Series | Time | Commit | What |
|---|---|---|---|
| `matrix-20261226-140726` | 14:07–14:18 | `81972b4`, the code before the task | hot partition, one run of 60 s |
| `matrix-20261226-141847` | 14:19–14:24 | `5a554b3`, the new code | the same |
| `matrix-20261226-142439` | 14:24–14:45 | `5a554b3` | 1250 and 1500 without skew, three runs of 120 s |
| `matrix-20261226-005923` | 00:59–01:20 | `b6be68a`, the code before the task | comparison for 1250 and 1500, [the experiment with a relay pause](#stage-7-the-experiment-with-a-relay-pause) |

The code of the new writers itself is in `65aba0c`; the next commit changes only documents.

### The hot partition

Run 6 of the matrix: 1500 payments per second, 90% to one merchant. The limiter is off and the merchant has no quota of its own, so the key is unsalted and its whole flow goes to one partition. `--ledger-batch 1` makes writing slow: a separate SQL command for every payment.

| | Before | After |
|---|---:|---:|
| Lag of the other partitions, max. | 1,399 | 7 |
| Hot partition lag, max. | 73,564 | 62,280 |
| Hot partition writes, peak, /s | 295 | 784 |
| Journal caught up in, s | 263 | 82 |
| Journal delay p50 / p99, s | 151 / 263 | 57 / 81 |
| p99 of the response to the other merchants, ms | 111 | 132 |
| Ledger, ms of processor time per payment | 0.60 | 0.34 |
| Docker, ms of processor time per payment | 3.06 | 0.71 |
| The whole test setup, ms of processor time per payment | 8.18 | 5.44 |
| `/invariants` | ok | ok |

Every payment used to wait for the commit of its offset as well. Now there is one commit for all partitions, once every 50 ms: hence both the speed and the lower CPU time of Docker, where Kafka runs. The hot partition still falls behind: 784 per second is less than the 1337 coming in. The batches of one payment are deliberate here; with ordinary ones there is no lag.

### Ordinary load

Medians of the valid runs, before → after:

| Rate | The whole test setup, ms per payment | PostgreSQL, ms per payment | Docker, ms per payment | p50 / p99 of the response, ms | Journal delay p50, ms | Journal delay p99, ms | Partition lag, max |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1250 | 5.69 → 5.51 | 1.57 → 1.68 | 1.86 → 1.61 | 89 / 124 → 91 / 132 | 152 → 80 | 300 → 143 | 61 → 35 |
| 1500 | 4.73 → 4.63 | 1.27 → 1.38 | 1.48 → 1.26 | 95 / 152 → 96 / 168 | 175 → 92 | 346 → 162 | 80 → 51 |

PostgreSQL CPU time per payment rose by 0.11 ms: the partitions no longer wait for each other, so the batches are smaller, and there are 2.5 times more commits in the journal database. Docker CPU time per payment fell by more, 0.22–0.25 ms. The cause was not investigated further.

All runs of the new code:

| Run | The whole test setup, ms | p50 / p95 / p99, ms | Journal delay p50 / p99, ms | Lag of all partitions: first half → second | Not sent | Unrelated processes | Thresholds |
|---|---:|---:|---:|---:|---:|---:|---|
| 1250a | 5.49 | 91 / 116 / 134 | 79 / 138 | 94 → 92 | 0% | 0.46 | passed |
| 1250b | 5.53 | 91 / 113 / 130 | 81 / 149 | 87 → 107 | 0% | 0.46 | passed |
| 1250c (invalid) | 5.35 | 92 / 120 / 142 | 84 / 163 | 103 → 99 | 0% | 0.70 | passed |
| 1500a | 4.64 | 96 / 132 / 200 | 92 / 165 | 125 → 142 | 0.06% | 0.51 | passed |
| 1500b | 4.63 | 95 / 124 / 145 | 91 / 162 | 113 → 121 | 0% | 0.47 | passed |
| 1500c | 4.59 | 101 / 136 / 168 | 94 / 161 | 137 → 138 | 0.09% | 0.58 | passed |

Lag is the average sum over the eight partitions. These are messages in flight: at 1500 per second, a little over a hundred pass in less than 0.1 s. Within the second half there is no noticeable growth: the slope is from −40 to +31 messages per minute, which is close to the spread of the measurements.

### The acceptance condition

It was written down in the [plan](stage-7.md#tasks) before the series.

| What | Condition | Result | Met |
|---|---|---|---|
| Hot: lag of the other partitions | at most 100 and 5 times less than before | 7 against 1399 | yes |
| Hot: writing the hot partition | no slower | 784 per second against 295 | yes |
| 1500 | 3 of 3 runs | 3 of 3 | yes |
| 1250 | 3 of 3 runs | the thresholds passed in three, two are valid | with a reservation |
| Lag in the second half | does not grow | steady, 92–142 messages over all partitions | yes |
| The journal catches up | in at most 5 s | in at most 1 s | yes |
| The whole test setup, ms per payment | at most 5.99 at 1250 and 5.03 at 1500 | 5.51 and 4.63 | yes |
| Journal delay at 1250 | p50 at most 162 ms, p99 at most 376 | 80 and 143, the worst p99 is 163 | yes |
| `/invariants` | ok in all runs | ok in all | yes |

Run 1250c is invalid: unrelated processes used slightly more than the allowed 0.7 of a logical processor. Matrix compares the value before rounding, so the report shows 0.70. The largest were the Windows service `svchost.exe` (0.17), Task Manager (0.10) and Windows Update (0.08). In all three runs at 1250 the numbers fit the condition, but 1250c exceeded the limit on unrelated load and is not among the valid runs. How the interference affected its numbers is not established: its p99 is higher than in the other two runs, while its CPU time per payment is lower. We accepted the two valid runs as sufficient to go on to task 7; this is an exception to the three-run rule.

## The check in the cloud

It went before the series, on an intermediate version of the code without a commit. These are preliminary observations used to judge the direction and the behavior on failures.

### The cloud setup

A cloud machine with 4 cores, Linux, PostgreSQL 16, Kafka 4.3.2. The database and Kafka respond faster here than on the laptop, so only the columns can be compared with each other. "Before" is the Ledger from commit `81972b4`, "after" is the same with parallel writers.

### The hot partition in the cloud

The same scenario 6, one 40-second run each.

| | Before | After |
|---|---:|---:|
| Lag of the other partitions, max. | 531 | 5 |
| Hot partition lag, max. | 29,983 | 12,067 |
| Hot partition writes, peak, /s | 945 | 1430 |
| Journal caught up in, s | 33 | 7.6 |
| Journal delay p50 / p99, ms | 23,780 / 32,125 | 5,711 / 9,010 |
| p99 of the response to the other merchants, ms | 84 | 82 |
| Ledger, ms of processor time per payment | 0.37 | 0.22 |
| The whole test setup, ms of processor time per payment | 2.13 | 1.96 |

The hot partition is also written faster: its writer waits neither for its neighbors nor for the commit of the offset after every payment. Since it is drained faster, the delay over all payments is smaller too.

### Speed and cost in the cloud

The Ledger only, without Payments.Api: a generator writes the messages to Kafka. Medians of three runs, with the old and the new code interleaved.

| | Before | After |
|---|---:|---:|
| A lag of 200,000 payments over all partitions, written per second | 62,900 | 142,800 |
| A lag of 150,000 in one partition, written per second | 64,200 | 66,300 |
| 1500 per second evenly: delay p50 / p99, ms | 27.4 / 32.5 | 21.4 / 27.0 |
| The same: Ledger, ms of processor time per payment | 0.073 | 0.055 |
| The same: PostgreSQL | 0.081 | 0.093 |
| The same: Kafka | 0.111 | 0.067 |

Kafka spends less because every batch of every partition used to commit its own offset, and now there is one commit for all partitions at most once every 50 ms. PostgreSQL spends slightly more: there are as many commands, but they run at the same time. The cause was not investigated further.

## Kafka client settings

A pause throws away everything the client has read ahead from this partition. After the pause it has to be requested again. A new request goes out only after the response to the previous one, and the broker holds that one for up to 500 ms if there is nothing new in the other partitions. Besides, the client does not request a partition that has been read with a reserve for another second.

With the default settings a lag in one partition was drained at 9,600 payments per second instead of 66,300. That is why `PaymentsConsumer` has `QueuedMinMessages` 10,000, `FetchWaitMaxMs` 50 and `FetchQueueBackoffMs` 10. The cost: without load the consumer polls the broker 20 times per second instead of twice.

## Failures under load

Checked in the cloud: 1500 payments per second, ordinary batches. After every failure the number of payments in the journal and `/invariants` were checked, and the committed offsets were recorded all the time.

| What was broken | What happened |
|---|---|
| Ledger killed (`kill -9`), twice | The new process waited 10 s for the partitions, which is the session timeout. `processed_payments` filtered out what was read twice |
| A second instance joined the group and left, three times | The journal never stopped for longer than 0.1 s |
| PostgreSQL crash-restarted, twice | 16 batches were not written, one per partition at each restart. The writers repeated them a second later |
| Kafka did not respond for 5 to 25 s, six times | Every time reading resumed by itself |
| The broker killed and started again | The journal stood still for 24 s and caught up in 10 s. The old code did the same |
| Three brokers, the group coordinator was gone for 12 and 15 s | The journal stood still for 22 s, the old code for as long ([a limitation](limitations.md)) |
| One partition is locked by another transaction, and Kafka was gone for 14 s | The others lagged by 3–11 messages and the locked one by 680, then the journal caught up. The former writer finished its batch when the partition already had a new one, and the offset did not go back |
| The journal is locked, 400,000 payments are waiting, six rebalances in 18 s | The process memory is 182 MB (141 without rebalances, 95 without load). Before the fix, when a revoked writer held its queue, it was 240 MB. The old and new writers together took all 16 database connections; [task 7](stage-7.md#tasks) closed this |
| Kafka was gone for 80 s | The commit waited for all 80 s. 0.2 s after Kafka came back the instance got its partitions again |
| The service is stopped while Kafka is unavailable | 25 s, the host's limit for a shutdown. The old code took as long |

## Why not the client's background commit

The Kafka client can commit by itself: the service marks the written offset (`StoreOffset`), and the client sends the marks once per `AutoCommitIntervalMs`. This variant was written and rejected. Kafka was gone for 15 s, and in one run out of eight the consumer did not return to the group. In that time the client had sent 178 commits, and the return waited for a response to each of them. Now the read loop sends the commit and waits for the response, so there is always only one in flight.

## Limitations

- The hot partition has one run each before and after, both on the laptop and in the cloud. The 200-fold difference is larger than any spread.
- The comparison at 1250 and 1500 is with a series of the same night, not with an adjacent one: there are 13 hours between them.
- Failures were checked only in the cloud.
- The scripts for checking speed and failures were written for the cloud machine; they are not in the repository.
- The key of a merchant with its own quota is salted, and its share is in every partition. When writing is slow, all of them lag, and parallel writers do not protect the neighbors.

## How to reproduce

Close the Claude application (in the tray too), Task Manager, the browser and the messengers.

```powershell
docker stop payments-mongo
git worktree add ..\Highload-before 81972b4
cd ..\Highload-before
dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
cd ..\Highload
Copy-Item ..\Highload-before\load\reports\* load\reports -Recurse
git worktree remove ..\Highload-before
dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3
docker start payments-mongo
```

The hot partition in the cloud:

```bash
dotnet run --project load/Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 40 --warmup 10 --background 10 --ledger-batch 1 --max-foreign-cores 4
```

# Stage 7: finishing a batch when a partition is revoked

On every rebalance Kafka takes all partitions away from an instance and hands them out again. The offset of a batch being written at that moment used to stay uncommitted, and the new owner read the batch once more. And if the database was stuck, the former writer held a connection, and together with the new writers they took the whole pool. Now a revocation waits up to 2 s for the writer, commits what has been finished, and cancels a stuck command ([plan, task 7](stage-7.md#tasks)).

Checked on 26 Dec 2026 only in the cloud: 4 cores, Linux, PostgreSQL 16, Kafka 4.3.2, one Ledger instance without Payments.Api. **These are preliminary numbers**: there was no series on the laptop, the scripts were written for the cloud machine, and they are not in the repository. "Before" is the code of the task 6 series (`65aba0c`), "after" is the code of this task, commit "Ledger: отзыв партиции дожидается её пачки" (Ledger: a partition revocation waits for its batch). All the "after" numbers were taken again after the review fixes. The second group member joins, reads nothing and leaves, so each of its visits is two rebalances, or one if the leave and the next join coincided.

| | Before | After |
|---|---:|---:|
| 1500 payments per second, 6 rebalances: read again, two runs | 0 and 30 | 0 and 0 |
| Draining 600,000 payments, 3 rebalances: read again, eight runs before and five after | from 1405 to 4500 | 0 in all |
| Time from the revocation of all eight partitions to their new assignment under full write load, median of five runs (min to max), ms | 16 (11–22) | 30 (9–44) |
| The journal is locked, 6 rebalances: concurrent write commands in the database, max | 16 | 8 |
| The same: process memory, max, MB, one run | 186 | 184 |
| A steady load of 1500 per second: delay from the creation of a payment to its posting p50 / p99, ms, two runs | 23.2 / 46.2 and 24.6 / 29.2 | 23.6 / 27.7 and 23.9 / 29.5 |

Reading again was harmless before too: `processed_payments` filtered out every payment. But it is extra work, and when draining a lag it cost up to 500 payments, a whole batch, per partition.

The cost is about 15 ms per rebalance under full load, by the medians; the spread is large. When the database is stuck, a revocation waits 2 s for the writers, and up to 5 s if the database does not respond to the cancellation either. The commit of the offsets is on top of this. All this time the group reads no new messages and starts no new batches.

**Stalls while draining a lag.** There were 20 runs in total: 8 on the old code and 12 on the new one, 7 of those before the review fixes and 5 after. In eleven of them writing stood still once for 2.3 to 3.7 s: in two on the old code and in nine on the new one.

- Fifteen runs have a timeline. Eight of them had a stall (seven new, one old), and the cause is in the experiment itself. The same half of the partitions went to the Ledger twice in a row, it read that half to the end, and the second half was held by the member that reads nothing. As soon as that member left, writing resumed within milliseconds. In the other seven the halves alternated, and there was no stall.
- Five runs have no timeline. Three of them had a stall (two new, one old), and its cause was not analyzed. Most likely it is the same.

**Failures under a load** of 1500 per second, the new code, one run each, the last failure three times. In all of them the number of payments in the journal equals the number sent, `/invariants` is ok, and the offsets did not go back.

| What was broken | What happened |
|---|---|
| A second instance joined the group and left, three times | The journal never stopped for longer than 0.1 s |
| PostgreSQL crash-restarted, twice | 16 batches failed and were repeated a second later, and the journal stood still for at most 1.1 s |
| Kafka did not respond for 15 s | The journal stood still for 25 s and caught up in 10 s. The extra 10 s look like the session timeout: that is how long the coordinator waits for the former member. This was not checked in the logs, and the run was not repeated on the old code |
| One partition is locked, and Kafka was gone for 14 s | The former writer's command was canceled, and the new one wrote the batch |
| The service is stopped while Kafka is unavailable | The shutdown took 25 s, the host's limit, as before. In three runs the journal stood still for 30, 38 and 39 s. The Kafka log explains the difference: if the coordinator still counts the former member in the group after coming back, the new one waits about 10 s until its session expires |

**How long canceling a command takes.** A separate experiment with Npgsql 11.0.0, one measurement each:

| State of the database | The canceled command ended after |
|---|---:|
| Responds | 0.03 s |
| The processes are frozen, `Timeout` 15 s (the default, as on the laptop) | 30 s |
| The network is gone, `Timeout=3` (as in k8s) | 6 s |

A revocation waits for the writers for at most 5 s in this case: the old writer finishes by itself, whenever it finishes. So frequent rebalances with a frozen database accumulate old writers. One run: 1500 payments per second, the PostgreSQL processes frozen for 45 s, six rebalances in a row.

| | |
|---|---:|
| Database connections before the failure | 8 |
| The whole pool, 16, is taken after | 13 s |
| Connections in total, max | 24 |
| Revocation while the writers are stuck | 5 s, one of seven 2 s |
| Payments sent and written | 59,992 and 59,992 |

The connections above the pool are most likely cancellation requests; this was not checked separately.

## How to reproduce

The numbers in the tables cannot be reproduced from the repository. The behavior itself is checked by tests against real Kafka and PostgreSQL instances:

```powershell
dotnet test --project tests\Ledger.Service.Tests\Ledger.Service.Tests.csproj
```

They cover a revocation, a service shutdown, canceling a stuck command and losing partitions (`Lost`). A PostgreSQL restart and an unavailable Kafka were checked only in the cloud.

# Stage 7: an end-to-end trace through Kafka

The trace of a payment used to end with its outbox row. Now it goes through the relay and Kafka to the journal batch ([how to read it](observability.md#the-trace-of-a-payment-through-kafka), [the decision](decisions.md)).

Checked on 28 Dec 2026 in the cloud: 4 cores, Linux, PostgreSQL 16, Kafka 4.3.2, one instance each of Payments.Api and the Ledger in Release, in-process stubs as the bank and the antifraud service, k6 on the same machine. **These are preliminary numbers**: the scripts were written for the cloud machine and are not in the repository. "Before" and "after" are the same code with `PaymentStore:TraceEvents` set to `false` and `true`. The [final series](#the-cost-of-the-trace-through-kafka) measured the cost on the laptop.

**The cost with 1% sampling.** 500 payments per second, three alternating pairs of 30 s after a warm-up. The table has medians, with the range in brackets:

| | Off | On |
|---|---:|---:|
| CPU time per payment: Payments.Api, the Ledger, PostgreSQL and Kafka together, ms | 3.04 (2.82–3.04) | 3.04 (2.71–3.10) |
| WAL per payment, bytes | 2759 (2738–2766) | 2771 (2740–2791) |
| Response to the client, median, ms | 56.5 (56.2–56.6) | 56.3 (56.0–56.6) |

The difference is smaller than the spread between runs: at this load the cost is not visible.

**Completeness.** A run at 500 per second with its warm-up, 1% sampling: 170 request traces, all 170 reached `outbox publish`, and 165 reached the journal batch. The check did not look into the other five; about as many are expected with 2% of payments declined by the bank, which never go to the journal.

**All traces, 100% sampling**, one run, 900 per second: no dropped requests, but a span kept at most 128 links, and 1216 links were dropped. This is the default OpenTelemetry limit, and batches of more than 128 payments exceed it ([limitation](limitations.md)). With 1% sampling no links were dropped.

## How to reproduce

The behavior is checked by tests:

```powershell
dotnet test --project tests\EndToEnd.Tests\EndToEnd.Tests.csproj
```

The cost on the laptop is measured by two series, with the trace through Kafka and without it:

```powershell
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250 --repeats 3 --kafka-trace off
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250 --repeats 3 --kafka-trace on
```

# Stage 7: the final series

What the code sustains after all the changes of stage 7 ([plan](stage-7.md), task 9): the same rates and outcomes as in the [baseline](#stage-7-the-baseline-before-the-changes) of 23 Dec 2026, the cost of the trace through Kafka, and the hot partition. Measured on 29–30 Dec 2026, commit `064dd27`.

## In short

- **The test setup sustains 2000 payments per second; the baseline was 750.** All seven rates, from 500 to 2000, met the thresholds in 3 runs out of 3. At 2000 the median p99 is 230 ms, and k6 could not send 0.42% of the payments in time.
- **The knee was not found, but there is little headroom at 2000.** It is the top rate of the series. p95 there is 168–190 ms against a threshold of 200, and the laptop's processor is 99% busy.
- **A payment takes less CPU time.** At 750 per second PostgreSQL spends 2.75 ms on it instead of 3.87 and Payments.Api 1.65 instead of 1.78, with 1.26 commits instead of 6.10.
- **The journal keeps up at 2000 too:** a payment reaches it in 113 ms (median), and after the load the journal catches up within a second.
- **The cost of the trace through Kafka is not visible:** 5.76 ms of CPU time per payment with it and 5.75 without.
- **One exception:** if the antifraud check rejects every single payment, 1000 per second meets the thresholds in only one run out of three. In the baseline none did.

## Test setup and method

The same laptop and the same method as in the baseline: three runs of 120 s, 30 s of background before each, a warm-up of 60 s, `--fresh`; the limiter is on, `FakeAntifraud` allows everything, the bank emulator has its default settings. k3d and `payments-mongo` are stopped, `synchronous_commit` is on, trace sampling is 1%.

| Series | Time | What |
|---|---|---|
| `matrix-20261229-212549` | 29 Dec, 21:26–21:46 | 500 and 750 |
| `matrix-20261229-214645` | 29 Dec, 21:46–22:37 | 1000–2000 |
| `matrix-20261230-003740` | 30 Dec, 00:37–00:48 | 1250, the trace through Kafka off |
| `matrix-20261230-004843` | 30 Dec, 00:48–00:59 | 1250, the trace through Kafka on |
| `matrix-20261230-005936` | 30 Dec, 00:59–01:05 | the hot partition |
| `matrix-20261230-010525` | 30 Dec, 01:05–01:49 | outcomes at 1000 |

All 40 runs are valid: unrelated processes took 0.18–0.50 of a logical processor against a limit of 0.7. `/invariants` is ok in all of them.

## Steps

Medians of three runs, baseline → final.

| Rate | Reached a final status, /s | Not sent | Response p50, ms | p95, ms | p99, ms | Thresholds |
|---|---:|---:|---:|---:|---:|---|
| 500 | 500 → 500 | 0 → 0% | 72 → 77 | 84 → 90 | 91 → 98 | 3 of 3 → 3 of 3 |
| 750 | 750 → 750 | 0 → 0% | 83 → 82 | 107 → 98 | 127 → 110 | 3 of 3 → 3 of 3 |
| 1000 | 988 → 1000 | 1.2 → 0.02% | 269 → 89 | 509 → 109 | 552 → 123 | 0 of 3 → 3 of 3 |
| 1250 | 1042 → 1250 | 17 → 0.01% | 478 → 95 | 541 → 124 | 580 → 151 | 0 of 3 → 3 of 3 |
| 1500 | 1084 → 1499 | 28 → 0.05% | 462 → 101 | 531 → 134 | 576 → 158 | 0 of 3 → 3 of 3 |
| 1750 | 1051 → 1745 | 40 → 0.23% | 478 → 108 | 545 → 156 | 576 → 219 | 0 of 3 → 3 of 3 |
| **2000** | **1102 → 1990** | **45 → 0.42%** | **456 → 117** | **525 → 178** | **562 → 230** | **0 of 3 → 3 of 3** |

CPU time per payment, baseline → final. Matrix did not yet compute the total for the baseline.

| Rate | PostgreSQL, ms | Payments.Api, ms | Ledger, ms | Total, ms | Commits | Payments per `INSERT` |
|---|---:|---:|---:|---:|---:|---:|
| 500 | 4.32 → 3.85 | 2.40 → 2.17 | 0.28 → 0.32 | 11.72 | 6.27 → 1.92 | 2.1 |
| 750 | 3.87 → 2.75 | 1.78 → 1.65 | 0.14 → 0.19 | 8.92 | 6.10 → 1.26 | 3.3 |
| 1000 | 3.47 → 2.00 | 1.45 → 1.30 | 0.06 → 0.14 | 7.06 | 5.99 → 0.84 | 5.4 |
| 1250 | 3.37 → 1.54 | 1.35 → 1.10 | 0.05 → 0.11 | 5.62 | 5.97 → 0.60 | 8.1 |
| 1500 | 3.33 → 1.27 | 1.37 → 0.97 | 0.05 → 0.08 | 4.80 | 5.97 → 0.46 | 10.8 |
| 1750 | 3.35 → 1.09 | 1.35 → 0.85 | 0.04 → 0.07 | 4.14 | 5.97 → 0.36 | 14.6 |
| 2000 | 3.30 → 0.93 | 1.34 → 0.78 | 0.04 → 0.05 | 3.63 | 5.97 → 0.29 | 19.7 |

- **The higher the rate, the less CPU time a payment takes:** batches grow by themselves while the previous one is being written. At 2000 one `INSERT` carries 20 payments on average.
- **Only 500 and 750 give a fair comparison of CPU time.** From 1000 on the baseline was already past the knee: about 1100 payments per second reached the service, whatever the requested rate.
- **At low load the cost of the stage shows.** At 500 per second p50 grew by 5 ms and p99 by 7: a payment waits for the batch window while the batches are still small.
- **The Ledger takes more CPU time,** 0.04–0.08 ms more per payment at rates up to 1000 per second: each partition has its own writer, and the batches are smaller.

The journal in the final series, medians of the runs. Lag is the average sum over the eight partitions, with the range over three runs:

| Rate | Journal delay p50 / p99, ms | Lag, first half | Lag, second half | Caught up in, s |
|---|---:|---:|---:|---:|
| 1250 | 84 / 152 | 97–106 | 101–106 | ≤ 1 |
| 1500 | 92 / 174 | 120–131 | 126–142 | ≤ 1 |
| 1750 | 100 / 197 | 144–175 | 157–170 | ≤ 1 |
| 2000 | 113 / 232 | 174–217 | 191–197 | ≤ 1 |

These are messages in transit: at 2000 per second two hundred of them pass in 0.1 s. Within the second half the slope is between −48 and +34 messages per minute, in both directions, so there is no growth.

## Outcomes

1000 per second, all payments with one outcome, baseline → final:

| Outcome | Not sent | p50 / p95 / p99, ms | PostgreSQL, ms | Payments.Api, ms | Commits | Thresholds |
|---|---:|---:|---:|---:|---:|---|
| mix | 0.81 → 0% | 239 / 436 / 497 → 89 / 109 / 123 | 3.43 → 2.07 | 1.43 → 1.31 | 6.00 → 0.83 | 0 of 3 → 3 of 3 |
| `captured` | 0.63 → 0% | 219 / 378 / 434 → 89 / 109 / 123 | 3.47 → 2.01 | 1.43 → 1.30 | 6.04 → 0.83 | 0 of 3 → 3 of 3 |
| `declined` | 0 → 0% | 76 / 96 / 112 → 78 / 96 / 111 | 2.67 → 2.04 | 1.50 → 1.41 | 4.12 → 1.27 | 3 of 3 → 3 of 3 |
| `voided` | 2.9 → 0.1% | 448 / 543 / 579 → 161 / 210 / 245 | 3.23 → 2.24 | 1.72 → 1.60 | 6.03 → 1.47 | 0 of 3 → 1 of 3 |

- **`voided` missed the thresholds in two runs:** p95 was 222 and 210 ms against a threshold of 200, and 199.4 in the third. Each such payment makes one more call to the bank, the void, and the transitions to `declined` and `voided` are written one at a time, without batches. Which of the two matters more was not measured. The usual mix has no such payments: the antifraud stub allows everything.
- The CPU time of the mix, added up from the outcomes by their shares, matches the measured one: 2.01 against 2.07 ms for PostgreSQL, 1.30 and 1.31 for Payments.Api, 0.84 and 0.83 commits.

**The money adds up.** In the second and third `captured` runs k6 sent 120,013 and 119,997 payments, and the journal grew by exactly 120,013 and 119,997. The `declined` and `voided` runs added none. After the outcomes series the two databases were reconciled in full, warm-ups included: 824,797 payments in `captured` and exactly 824,797 in the journal, plus 421,812 `declined` and 427,981 `voided`. None were left in `created` or `authorized`.

## The cost of the trace through Kafka

1250 per second, 1% sampling, first three runs without the trace, then three with it. Medians, with the range in brackets:

| | Off | On |
|---|---:|---:|
| Total CPU time per payment, ms | 5.75 (5.70–5.76) | 5.76 (5.74–5.76) |
| PostgreSQL, ms per payment | 1.61 (1.58–1.61) | 1.64 (1.62–1.64) |
| Response p50 / p99, ms | 94.8 / 141 | 94.1 / 137 |
| Journal delay p50 / p99, ms | 83 / 141 | 83 / 149 |

The total differs by 0.01 ms, thirty times less than the limit. PostgreSQL took 0.03 ms more, but the series ran one after the other and did not alternate, so this cannot be attributed to the trace. The trace stays on.

## The hot partition

Run 6 with `--ledger-batch 1`, one run of 60 s, as in [task 6](#stage-7-parallel-ledger-writers). It was repeated because task 7 changed the writers.

| | 26 Dec 2026 | 30 Dec 2026 |
|---|---:|---:|
| Lag of the other partitions, max. | 7 | 5 |
| Writes to the hot partition, peak, /s | 784 | 782 |
| The journal caught up in, s | 82 | 88 |
| p99 for the other merchants, ms | 132 | 122 |
| Total CPU time per payment, ms | 5.44 | 6.12 |

The other partitions still do not wait. A payment took 0.68 ms more in total, almost all of it in Docker, where Kafka runs (1.36 instead of 0.71). Under the usual load Docker also took more, by 0.31 ms at 1250 and 0.34 at 1500, but the total grew only by 0.11 and 0.17. The cause was not investigated.

## Conditions recorded before the series

| What | Condition | Result | Met |
|---|---|---|---|
| 1000 and 1250 | 3 runs of 3, all valid at 1250 | 3 of 3, all valid | yes |
| 1500 (desired) | 3 of 3 | 3 of 3, and also 1750 and 2000 | yes |
| p99 at 750 | at most 152 ms | 110 | yes |
| CPU time per payment | PostgreSQL, Payments.Api and commits below the baseline | below it at every rate | yes |
| The trace through Kafka | at most 0.3 ms more per payment | 0.01 | yes |
| Hot partition: lag of the others | at most 100 | 5 | yes |
| `/invariants` | ok in every run | ok in 40 of 40 | yes |

## Limitations

- The knee of the current code was not found: 2000 is the top rate. The generator runs on the same machine and itself takes 0.58 ms of CPU time per payment.
- The antifraud service is a stub inside Payments.Api. These numbers have not been checked with the real service ([backlog, item 13](backlog.md#13-load-criteria-and-antifraud-diagnostics)).
- Each run is two minutes long. How the setup behaves at 2000 per second for hours was not checked.
- The pair for the trace ran one after the other, without alternating.

## How to reproduce

Close the browser, messengers, Task Manager and the Claude app. The PostgreSQL disk had 20–22 GB free before the series.

```powershell
k3d cluster stop highload
docker compose up -d
docker stop payments-mongo
dotnet run --project load\Matrix -c Release -- --fresh --rates 500,750 --repeats 3
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250,1500,1750,2000 --repeats 3
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250 --repeats 3 --kafka-trace off
dotnet run --project load\Matrix -c Release -- --fresh --rates 1250 --repeats 3 --kafka-trace on
dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000 --outcomes mix,captured,declined,voided --repeats 3
docker start payments-mongo
```
