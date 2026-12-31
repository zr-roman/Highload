# Matrix: the payment load matrix

**English** | [Русский](README.ru.md)

Matrix runs six load scenarios against the payment platform and collects the results in one report. The scenarios compare an even flow with a load that has a "hot" merchant, with and without the rate limiter. The tool also measures the outbox and Ledger lag and checks the invariants of the journal.

This is a scenario for a **local setup**: Kafka and Redis run in Docker Compose, PostgreSQL runs locally, and Matrix itself starts the bank emulator, Payments.Api and Ledger.Service. It does not test the existing Kubernetes cluster through Traefik. The results of earlier experiments and their limitations are described in the [load report](../../docs/load-testing.md).

The tool is designed for **Windows and PowerShell**: the commands below, the hint on installing k6 and the check of the Docker priority are all oriented to them. Running on Linux and macOS is not described here and has not been tested.

## What you need before running

- Docker Desktop and the running containers of the project from `docker compose`.
- The .NET 10 SDK, Go and k6, available from PowerShell. Git is needed so that the report includes the commit and a mark of uncommitted changes.
- PostgreSQL with the databases `payments` and `ledger`, at `localhost:5433` by default, and a configured password for the connection. Kafka is expected at `127.0.0.1:9092` and Redis at `127.0.0.1:6379`. The addresses are read from the `appsettings.json` of the services; how to set up the databases and the password is described in the [setup guide](../../docs/running.md#running-the-platform-locally-windows-powershell).
- Free ports `5100`, `5200` and `5300`: Matrix starts Payments.Api, Ledger.Service and the bank emulator on them. With several instances the following ports are used as well, for example `5101` and `5201`. With `--antifraud` port `5400` (the antifraud service's HTTP) is also needed, and for gRPC `5401`. If a port is taken, Matrix does not start and stops with an error: it starts its own services and does not connect to others, so stop whatever is running on these ports, for example a service or a container left over from a manual run.
- Free space for data and reports; the load creates payments and postings. Run it on a separate test data set and do not combine it with other load experiments.

All the commands below are run from the repository root, the directory that contains `src` and `load`. Start Docker Compose:

```powershell
cd <repository root>
docker compose up -d
```

Make sure that the local PostgreSQL is already running. Before a series Matrix checks that the dependencies and ports are available. If there is no dashboard on port `4317`, it warns that part of the telemetry will be lost.

On Windows Matrix also checks the priority of the process that serves the Kafka port. If the priority is not `Normal` (for example, Docker runs in efficiency mode), **the run is aborted with an error**: under load, data transfer through this port almost stops. Turn off efficiency mode for this process in Task Manager and start Matrix again. If Windows does not show the priority of the process, Matrix only warns about it.

## Running

Help with all the available parameters:

```powershell
cd <repository root>
dotnet run --project load\Matrix -c Release -- --help
```

By default all six scenarios run, each twice for 120 seconds, with a 60-second warm-up after starting Payments.Api:

```powershell
dotnet run --project load\Matrix -c Release
```

For a shorter check you can choose individual scenarios and one run of each:

```powershell
dotnet run --project load\Matrix -c Release -- --runs 3,6 --repeats 1 --duration 60
```

Steps without a hot merchant at a given rate (stage 7), instead of the matrix scenarios:

**`--fresh` in the examples below deletes data**: the Kafka topics with payments and the contents of the `payments` and `ledger` databases ([details](#cleanup-and-prefilling)). Use it only in a test environment.

```powershell
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250,1500,1750,2000 --repeats 3
```

CPU time per payment, separately by outcome:

```powershell
dotnet run --project load\Matrix -c Release -- --fresh --rates 1000 --outcomes mix,captured,declined,voided --repeats 3
```

### How long it takes

The full default matrix (six scenarios run twice each, 120 seconds of load) takes **about 49 minutes**. Each run takes the load time, 30 seconds of background measurement, three pauses of 12 seconds (PostgreSQL reports its commit counters with a delay of up to 10 seconds) and about 40 seconds more for starting and stopping k6, waiting until the platform works through the backlog, and checking `/invariants`; the warm-up and the start of the services in each of the two scenario groups come on top. Matrix prints an estimate at the beginning. It does not include the build, the `--fresh` cleanup and waiting for the recovery queue: recovery picks up a payment without a bank answer no sooner than after 30 seconds.

On the first run Matrix itself builds Payments.Api and Ledger.Service in the Release configuration, and with `--antifraud` also the Docker image of the antifraud service, so the start may take noticeably longer.

### Settings of the services

Matrix starts the services in Release, with 1% trace sampling and metrics exported once a second. It does not pass on to them the settings of the PowerShell window it runs in: `Acquirer__Mode` and other `Section__Key` variables, `BANK_*`, `OTEL_*` and `K6_*`. A setting left over from an earlier experiment therefore does not affect the measurement.

### Order of execution

The scenarios with the limiter go first, then Payments.Api is restarted without the limiter and the scenarios without it run (currently this is scenario 6). With `--outcomes` each outcome has its own group: the bank emulator and Payments.Api are restarted with different settings and warmed up again. Within a group the runs go through the scenarios in round-robin order (1a, 2a, …, 1b, 2b, …), so that a slow minute of the laptop is spread across the scenarios instead of falling on one of them.

Before every background measurement, including the one after the warm-up, and before restarting the services, Matrix waits until the recovery queue `pending_payments` and the outbox are empty and the Ledger lag is zero: otherwise the work on the previous load's payments would be counted in the next measurement.

During a series do not use the laptop, and close the browser, chats and Task Manager: the generator, the database and the services share one processor with them.

### Invalid runs

A run is invalid if:

- the `pending_payments` queue did not empty within 5 minutes after the load;
- no payment was created, for example the limiter answered 429 to every request: k6 does not count that as an error;
- the queue is empty, but at least one payment was left without a final status: recovery does not know about it and will not finish it;
- in a run of a single outcome (`--outcomes captured`, `declined` or `voided`) less than 99% of the payments **created** ended with the required outcome;
- unrelated processes (everything that does not belong to the test setup: the browser, the antivirus, Windows itself) took on average more than the threshold over the load window: 0.7 of a logical processor or the value of `--max-foreign-cores`. The threshold was chosen on a laptop with 8 logical processors, where they took 0.2–0.6 in calm series; for another machine it has to be chosen again. The threshold of the series is written in the report, and the reason names the three processes with the highest CPU usage;
- `/invariants` returned `ok: false` or did not answer after the run: the numbers of a platform whose journal is not known to be right are not a result;
- a captured payment has no postings in the journal although the outbox and the Ledger lag are empty: `/invariants` does not see such a loss. The first 20 identifiers are in `run-<label>-missing.txt`;
- the Ledger rejected at least one event during the run (the table `rejected_events` grew).

Such a run stays in the report with its reason and its numbers, but is not included in the medians or in the check of the outcome costs; next to the name of the run you can see how many runs are in the median. The series continues when the queue empties: Matrix waits for it for up to 15 more minutes and then **stops the series** with an error and the code `1`. The finished runs stay in the report. If only payments in manual review (`manual_review`) are left in the queue, the series stops at once: recovery no longer picks them up, and there is nothing to wait for.

After `ok: false` Matrix also **stops the series** with the code `1`: the check reads the whole journal, so every following run would fail it too. Look into the cause before the next series with `--fresh`: it deletes the data. A run without an answer, with lost postings or with rejected events does not stop the series: it does not affect the check of the following ones.

### Verification after the series

After the last run, while the platform is still up, Matrix runs [`Ledger.Service --verify`](../../docs/observability.md#reconciling-the-ledger-with-paymentsapi---verify): it compares every captured payment with its postings, including the amounts and the accounts. The output is in `table.md` and `ledger-verify.log`.

- With `--fresh` all the data in the databases belongs to this series. If the verification found a difference or did not finish, no scenario passes, and the exit code is `1`.
- Without `--fresh` it is only a warning: the difference may be left from earlier series.
- With `--prefill` the verification is skipped: those payments are not in the journal on purpose.

If the series was stopped earlier, there was no verification, and the "Засчитан" marks in the report are preliminary.

### Which scenarios pass

An overload is a result, not a measurement error, so it is marked separately from invalid runs. The report has four marks:

| Column | Condition | If it does not hold |
|---|---|---|
| "(недействителен)" next to the name | the measurement is reliable and the journal is right (see above) | the run is not in the medians |
| "Нагрузка подана" (load delivered) | losses do not exceed 1% of planned payments. Losses include dropped k6 iterations (`dropped_iterations`) and HTTP 429 responses, except those for the hot merchant when the limiter is enabled | the run stays in the medians, and its p99 has the sign "≥" |
| "Пороги" (thresholds) | the latency and error thresholds of `load/payments.js` hold | the run stays in the medians |
| "Засчитан" (passed) | all of the above, in every run of the scenario, and the verification of a series with `--fresh` found no differences | the platform is not shown to sustain this rate |

Runs with dropped payments are kept in the medians on purpose. k6 usually drops iterations because the platform answers slowly and all virtual users are waiting; without such runs only the lucky ones would be left. The p99 of such a run is a lower bound: the payments that were not sent have no response time.

HTTP 429 responses for regular merchants always count as losses because those payments never reach processing. In the Matrix scenarios a regular merchant sends at most 31 requests/s against a limit of 200 requests/s. With the limiter enabled (as in scenario 5), 429 responses for the hot merchant are expected and excluded from losses. Scenario 6 disables the limiter, so `LostRequests` includes every 429 response, including those for the hot merchant.

[MatrixRun.cs](MatrixRun.cs) sets `MaxLostLoadPercent = 1`. Exactly 1% loss satisfies `LoadDelivered`.

```text
LostRequests = K6.Dropped + K6.OtherRateLimited + (Run.Limiter ? 0 : K6.HotRateLimited)
LoadDelivered = LostRequests × 100 ≤ Run.Rate × DurationSeconds × MaxLostLoadPercent
```

In [payments.js](../payments.js), k6 treats HTTP 429 as an expected response. Losses can therefore exceed 1% even when the latency and error thresholds hold. In that case Matrix sets `LoadDelivered = false` and `Passed = false`.

"Засчитан" does not check the number of runs: the rule of at least three is up to you (`--repeats 3`).

### Stopping and exit codes

The first Ctrl+C stops the work and starts a regular shutdown of the test setup's processes; a second one may interrupt it. The completed runs stay in the report.

| Code | Value |
|---|---|
| `0` | the series was completed |
| `1` | error: wrong parameters, the preflight check failed, the platform crashed, the recovery queue did not empty, the journal invariants are broken, or the verification after a series with `--fresh` did not pass |
| `130` | stopped with Ctrl+C |

## Matrix scenarios

| No. | Target load | Share of the hot merchant | Limiter |
|---|---:|---:|---|
| 1 | 1000 requests/s | 0% | on |
| 2 | 1000 requests/s | 50% | on |
| 3 | 1000 requests/s | 90% | on |
| 4 | 1500 requests/s | 0% | on |
| 5 | 1500 requests/s | 90% | on |
| 6 | 1500 requests/s | 90% | off |

This is the **requested** rate, not necessarily the achieved one. k6 may drop iterations if the platform or the generator lacks resources; the report shows this in the column "Нагрузка подана" ([details](#which-scenarios-pass)). The runs within a group go through the scenarios in round-robin order, so that the influence of a temporary load on the laptop is spread between them.

## Main parameters

| Parameter | Purpose |
|---|---|
| `--runs 3,6` | Choose scenarios by number; without the parameter all six run. |
| `--repeats N` | The number of runs of each scenario; `2` by default. |
| `--duration S` | The duration of the load in seconds; `120` by default, at least `10`. |
| `--warmup S` | The duration of the warm-up after the start; `60` by default, `0` turns the warm-up off. |
| `--rates 1000,1250` | Steps without a hot merchant, with the limiter, at the given rate (from `10`), instead of the scenarios; cannot be combined with `--runs` and `--rate`. |
| `--outcomes mix,captured,declined,voided` | How the payments of the run end: `mix` as in the ordinary setup (the default), the others mean all payments with a single outcome. Each run is repeated for each outcome. `captured`, `declined` and `voided` cannot be combined with `--antifraud` and `--bank-fails-hot`. |
| `--background S` | How many seconds of background are recorded before each run; `30` by default, at least `10`. |
| `--rate N` | Set another rate for scenario 3; requires `--runs 3`. The warm-up then runs at no more than 1000 requests/s. |
| `--instances N` | The number of Payments.Api instances; `1` by default. k6 sends them requests in turn. |
| `--ledgers N` | The number of Ledger.Service instances; `1` by default. Kafka splits the partitions between them. |
| `--ledger-batch N` | The maximum size of a Ledger batch; `1` writes payments one by one. Without the parameter the service's setting is used. |
| `--max-foreign-cores C` | How many logical processors unrelated processes may take before a run becomes invalid; a number above zero with a decimal point, `0.7` by default. Change the threshold before a series, not according to its result. |
| `--reset-on-close on\|off` | `on`: Npgsql resets the connection with `DISCARD ALL` when it is taken from the pool again; `off`: it does not (`No Reset On Close=true`). Without the parameter, as in `appsettings.json`. Needed to repeat the stage 7 experiment. |
| `--insert-batching on\|off` | `on`: Payments.Api writes the payments that arrived within a 2 ms window with one `INSERT`; `off`: each with its own. Without the parameter, as in `appsettings.json`. |
| `--transition-batching on\|off` | `on`: Payments.Api writes the transitions to `authorized` and to `captured` in batches, one command per batch; `off`: each transition with its own. Without the parameter, as in `appsettings.json`. |
| `--async-authorized on\|off` | `on`: the transition to `authorized` does not wait for the write to disk (`synchronous_commit = off` for one command); `off`: it waits like the others. Without the parameter, as in `appsettings.json`. |
| `--relay-pause MS` | How many milliseconds the relay waits after each batch it has sent (`Outbox:BusyDelayMs`): the batches for Kafka are larger, and payments reach the journal later, by the length of the pause at most. `0` means no pauses. Without the parameter, as in `appsettings.json`. |
| `--kafka-trace on\|off` | `on`: the trace of a sampled payment goes through the outbox and Kafka to the journal (`PaymentStore:TraceEvents`); `off`: it ends with the outbox row. Without the parameter, as in `appsettings.json`. |
| `--redis-pause S` | Pause Redis commands for the given number of seconds in the middle of each run; the pause must be shorter than the load. The details are in the section on cleanup. |
| `--hot-quota N` | Give the hot merchant a separate quota in requests per second; the burst is `2N`. |
| `--bank-fails-hot` | The bank emulator answers 500 to every authorization of the hot merchant and serves the others as usual. |
| `--antifraud` | Connect the real antifraud service in a container. Without the parameter a stub that allows payments is used: such series measure the payment path and stay comparable with those made before the saga. The service itself is measured by [load/AntifraudBench](../AntifraudBench/README.md). |
| `--antifraud-workers N` | The number of antifraud processes; `4` by default, requires `--antifraud`. |
| `--antifraud-velocity N` | The limit of checks per merchant per minute; `300` by default, requires the antifraud service. **Not suitable for every scenario**, see below. |
| `--antifraud-grpc` | Turn the antifraud service on and call it over gRPC instead of HTTP. |
| `--grpc-channels N` | The number of gRPC channels from `1` to `32`; a value above one requires `--antifraud-grpc`. |
| `--grpc-trace` | Turn on gRPC tracing; requires `--antifraud-grpc`. |
| `--stale-index on\|off` | Create or drop the experimental partial index for finding stuck payments. Changes the schema of the local database. |

### The antifraud limit and the choice of scenarios

The antifraud limits the number of checks per merchant per minute. Matrix rejects a run in advance if the limit is not above the load on one of the other (not hot) merchants: otherwise the antifraud service would deny most of their payments, and the series would measure cancellations rather than the check itself. The load on one ordinary merchant with 50 merchants (49 ordinary and one hot):

| Scenario | Payments per minute per merchant | Is the default `300` suitable |
|---|---:|---|
| 1 | ≈ 1224 | no, the run ends with an error |
| 2 | ≈ 612 | no, the run ends with an error |
| 3 | ≈ 122 | yes |
| 4 | ≈ 1837 | no, the run ends with an error |
| 5 | ≈ 184 | yes |
| 6 | ≈ 184 | yes |

So with `--antifraud`, scenarios 1, 2 and 4 need `--antifraud-velocity` with a value above the one shown; for example, the help uses `1000000` for scenarios 1 and 4. If you change the rate with `--rate`, the load is recalculated: `rate × (1 − share of the hot merchant) / 49 × 60`. A hot merchant without its own quota is subject to the same limit: the antifraud service denies the payments above it, and they are canceled.

An example for scenarios 1 and 4:

```powershell
dotnet run --project load\Matrix -c Release -- --fresh --runs 1,4 --repeats 3 --antifraud --antifraud-velocity 1000000
```

## CPU time per payment

For every run Matrix calculates how much CPU time of PostgreSQL, Payments.Api, the Ledger, k6, Docker and all of them together, and how many commits, went into one payment that reached a final status (`captured`, `declined`, `voided`) according to the `payments` database. A 202 response does not count as an outcome.

- **The window** runs from the start of k6 until the outbox, the lag and the recovery queue are empty: the work of the relay, the Ledger and recovery is included.
- **The background** is recorded before every run without load, with the same measurements once a second, and subtracted: the consumption per second multiplied by the length of the window. The background of every run is in the report: a spike (for example, autovacuum after the previous run) is visible there and distorts the result.
- **Docker** is `vmmemWSL` and the Docker Desktop processes: Kafka, Redis and the other containers. They cannot be told apart from outside.
- **The whole test setup** is all its processes together: the same columns, the bank emulator and Matrix itself, without unrelated processes. This number shows whether a payment takes less CPU time overall: what one process saved may have been taken by another. That was the case with writing transitions in batches: PostgreSQL and Payments.Api began to spend 17% less, while the total stayed the same.
- **Commits** are the growth of `xact_commit`. Payments.Api works with `No Reset On Close=true`, so one command gives one commit: a captured payment has three, a declined one two, plus a share of the relay. With the batched insert a payment has a share in the batch commit instead of a whole insert commit, and with transitions written in batches, also instead of the transition commits. With `--reset-on-close on`, as before 24 Dec 2026, there are twice as many commits: Npgsql sends `DISCARD ALL` every time a connection is taken from the pool, and PostgreSQL counts it as a separate transaction.
- **WAL writes** show how many times PostgreSQL wrote the log to disk (`wal_write` in `pg_stat_wal`), for the whole server. A commit that does not wait for the disk stays in "Commits" but saves a write. The flush counter `wal_sync` would not do here: on Windows PostgreSQL writes the log in the `open_datasync` mode by default, where the write itself waits for the disk, and `wal_sync` is always zero. Since PostgreSQL 18 there is no `wal_write` in `pg_stat_wal`, and the column shows a dash.
- **Payments per INSERT** shows how many rows one command wrote, the average and p95. It is calculated from the database: `created_at` is the start of the transaction, and it is the same for the payments of one command. Commands that wrote no rows are not visible, and two commands started in the same microsecond count as one (about 0.1% at 1000 per second). Without the batched insert this is 1.0.
- **Payments per captured write** is the same for the transition to `captured`, among the payments created during the run: those moved by one command have the same `updated_at`. There is no such number for `authorized`: the next transition writes its own time over it. Without transitions written in batches this is 1.0.
- **Journal delay** (in the medians and in the table of runs) is the time from a payment's transition to `captured` until its postings, p50 and p99: the outbox, the relay with its pause, Kafka and the Ledger batch. It is calculated from `payments.updated_at` and `postings.created_at`: both databases are on one server and share one clock. Payments that are not in the journal are not included: they make the run [invalid](#invalid-runs).
- **By outcome**, the CPU time is measured in separate runs (`--outcomes`). In a mixed run the processor time belongs to processes, not to payments, and it cannot be divided between `captured` and `declined`. `captured` means the bank declines nothing, `declined` means it declines everything, and `voided` means it approves everything while `FakeAntifraud` denies everything. If the series also has `mix`, the report compares the CPU time of the mix calculated from the outcome shares with the measured one.
- **Limitation:** the outcome groups go one after another, not in round-robin order, so slow minutes of the laptop may fall on one outcome. A difference smaller than the spread between runs should not be treated as a conclusion.
- Processor time is read only on Windows; administrator rights are not needed. Processes are told apart only by name, and this has a cost:
  - all `postgres.exe` processes are counted as the test setup's database. Another PostgreSQL instance will not be counted as an unrelated process, and its load, if it grew after the background measurement, will inflate the CPU time per payment;
  - `vmmemWSL` is the whole WSL virtual machine. Applications inside it and extra Docker containers are counted as part of the test setup, and the unrelated process threshold does not catch them.

  Before a series, stop any other PostgreSQL, applications in WSL and unneeded containers. The list of running containers is in the report.

## Cleanup and prefilling

**`--fresh` deletes data.** Before the start Matrix deletes the Ledger consumer group and the Kafka topics `payments.captured` and `payments.finalized`, and then clears the tables of the `payments` and `ledger` databases. Use the parameter only in a separate test environment whose data may be deleted. If the cleanup is interrupted, some of its steps may already have been carried out.

Compare only series with the same starting point, for example those run with `--fresh`: the `/invariants` check and the search for stuck payments in `PaymentRecovery` slow down as the tables grow.

`--prefill N` creates `N` captured payments one day old in advance and requires `--fresh`. Large values take up space and lengthen the preparation. Together with `--stale-index` this mode is intended for experiments with finding stuck payments in a large table; it changes the data and the schema of the local test setup.

With `--antifraud`, before the runs Matrix clears Redis database number `1`, which the antifraud service uses, and manages the container named `highload-antifraud-matrix`, including deleting a leftover container with this name.

`--redis-pause` runs `CLIENT PAUSE` on the **shared** Redis from Docker Compose: for the given time all clients of this Redis wait for a response, not only Payments.Api. Do not use this mode if other processes use the same Redis. The antifraud service also works with this Redis (database `1`), so the pause affects it too.

All these modes should be used only in a separate test environment.

## Results

Each run creates the directory `load/reports/matrix-<date-time>/`. `table.md` contains the summary, the results of the runs and their times, for finding them in the dashboard; the report is updated as the runs finish. The `load/reports/` directory is excluded from Git, so results meant for publication have to be selected and described in the documentation separately.

The directory also holds the following (where `<label>` is the scenario and run letter, for example `3a`; for a step, `1250a`; for an outcome, `1000-declined-a`):

- `run-<label>.json` and `run-<label>.txt`: the k6 results and log;
- `run-<label>.html`: the export of the k6 dashboard;
- `run-<label>-backlog.csv`: the outbox and Ledger lag by second;
- `run-<label>-cpu.csv`: all processes of the laptop: how many logical processors each took in the background and in the load window;
- `run-<label>-summary.json`: the summary of the run, only with `--antifraud`; its `Passed` does not take the verification after the series into account;
- `run-<label>-invariants.json`: the response of the Ledger's `/invariants`;
- `run-<label>-missing.txt`: the first 20 captured payments without postings, if there are any;
- `ledger-verify.log`: the verification of the journal against Payments.Api after the series;
- the logs of the test setup's processes: the bank emulator, Payments.Api, Ledger.Service, and with `--antifraud` also the antifraud service and the build of its image.

The report also records the configuration of the test setup (processor, memory, PostgreSQL settings, connection pool, running containers, warm-up), the commit, the k6 version, the priority of the Docker process and a mark of uncommitted changes. For reproducible measurements keep the repository clean, otherwise the result cannot be tied unambiguously to a version of the code.

During a series Matrix checks that the recovery queue and the outbox are empty and that the Ledger has no lag before a run, and `/invariants`, the postings of every captured payment and the rejected events after it. Also look through the service errors: one successful run does not prove that the platform sustains the given rate on another machine or in another configuration.

## Tests

Background subtraction, the CPU time per payment, parameter parsing, the rules for invalid runs and the marks of the scenarios that pass are covered by the tests in [`tests/Matrix.Tests`](../../tests/Matrix.Tests). They need neither the test setup nor Docker:

```powershell
dotnet test --project tests\Matrix.Tests\Matrix.Tests.csproj
```
