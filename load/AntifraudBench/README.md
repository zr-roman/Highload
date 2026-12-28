# AntifraudBench: load testing of the antifraud service

**English** | [Русский](README.ru.md)

AntifraudBench measures the antifraud service at different request rates and numbers of Uvicorn processes. It runs the service and the k6 generator in Linux containers on one Docker Compose network next to the project's Redis (`payments-redis`), collects the k6 results, container CPU figures and Redis data, and then builds a report.

This is a **direct measurement of the antifraud service**, without the Payments API and the payment saga. It does not test the Kubernetes cluster through Traefik. The results of earlier series and the limitations of the laptop are described in the [load report](../../docs/load-testing.md#stage-4-antifraud-second-measurement-on-linux); the method of comparing HTTP and gRPC is in the [experiment plan](../../docs/antifraud-grpc-plan.md).

## What you need before running

- **Windows and PowerShell.** The commands below are given for them; Linux and macOS have not been tested.
- **Docker Desktop** with a running Linux Engine and internet access: the antifraud image has to be built and the k6 image pulled.
- **.NET 10 SDK.**
- **`git` in `PATH`.** The program writes into the report the commit the measurement was made from and marks uncommitted changes. Without `git` it stops right after building the image and pulling k6, before the measurements start.
- **A locally installed `k6`** (by default): the program reads its version to choose the matching `grafana/k6` image. Instead, the image can be given explicitly with `--k6-image`; the load generator still runs in a container.
- **Free CPU and memory** for the antifraud service, Redis and k6. On a laptop, Kubernetes and other applications competing for resources affect the results. AntifraudBench does not stop them for you.
- **The whole repository.** The program can be run from the repository root or a subfolder: it searches up the directories for the file `payments-platform.slnx`. It also needs the Docker Compose file with the `redis` service, `src/antifraud-service/Dockerfile`, the scenario `load/antifraud.js` and the directory `src/antifraud-service/antifraud` (the proto files for gRPC).
- **Free space** for Docker images and reports.

The program checks Docker. If the Redis container `payments-redis` is not running, it starts the `redis` service with `docker compose up -d redis`; then it finds its network and (unless `--no-build` is given) builds the antifraud image `highload-antifraud:bench`. The k6 image is pulled with `docker pull` before the series.

**Attention: AntifraudBench clears Redis database no. 2 of the `payments-redis` container (`FLUSHDB`) before every measured step and before the warm-up (if enabled).** Run it only with a disposable Redis instance whose database no. 2 may be deleted. The program also forcibly deletes containers named `highload-antifraud-bench` and `highload-antifraud-bench-k6` if they already exist. Do not run two instances of AntifraudBench at once, and do not run other load tests on the same machine at that time.

## Running

Help on the parameters (from the repository root):

```powershell
cd <path to the repository root>
dotnet run --project load\AntifraudBench -c Release -- --help
```

A short series: one process, two rates, one run each:

```powershell
dotnet run --project load\AntifraudBench -c Release -- --workers 1 --rates 200,400 --repeats 1
```

A full series with the default settings: `1`, `2` and `4` processes, rates of `300`, `600`, `1000` and `1500` requests per second, two runs of each combination:

```powershell
dotnet run --project load\AntifraudBench -c Release
```

A direct gRPC check. If `k6` is not installed locally, the image has to be given explicitly, as in the example:

```powershell
dotnet run --project load\AntifraudBench -c Release -- --workers 1 --rates 200 --repeats 1 --grpc --k6-image grafana/k6:2.2.0
```

### How long it takes

Net load time: `number of process configurations × (warm-up + number of rates × runs × step duration)`. The default series has three configurations (1, 2 and 4 processes), so this is `3 × (15 + 4 × 2 × 30)` = 765 seconds, about 13 minutes. Building the image, pulling k6 and starting the containers come on top (with a check that all Uvicorn processes are up, taking up to 60 seconds for each configuration).

### Stopping

The first Ctrl+C requests a stop and a regular cleanup of the created containers; a second one may interrupt the cleanup. Steps already completed are written to the report, and the interrupted step is not. If the program was terminated by force, the leftovers can be removed by hand before the next run (the next run also deletes them itself):

```powershell
docker rm -f highload-antifraud-bench highload-antifraud-bench-k6
```

Exit codes: `0` means the series was completed, `1` an error of the environment or the parameters (the message explains what to do), `130` a stop with Ctrl+C.

## Parameters

| Parameter | Purpose |
|---|---|
| `--workers 1,2,...` | The number of Uvicorn processes; a separate series is run for each value. `1,2,4` by default. |
| `--rates 300,...` | The target rates of checks per second. `300,600,1000,1500` by default. |
| `--repeats N` | The number of runs of each step; `2` by default. |
| `--duration S` | The duration of a measured step in seconds; `30` by default, at least `10`. |
| `--warmup S` | The duration of the warm-up after starting each variant of the service; `15` by default, `0` turns the warm-up off. The first rate from `--rates` is used. The warm-up is not measured. |
| `--redis-timeout-ms N` | The Redis timeout in milliseconds (the service's `ANTIFRAUD_REDIS_TIMEOUT_MS` variable); `20` by default. |
| `--max-in-flight N` | The limit on concurrent checks per process (the `ANTIFRAUD_MAX_IN_FLIGHT` variable); `0` turns the limit off. Without the parameter the service's own setting is used. |
| `--cpus C` | The CPU limit of the antifraud container in logical cores; `0` by default, meaning no limit. A fractional value is written with a point. Redis and k6 are not limited. |
| `--k6-image IMAGE` | An explicit k6 Docker image instead of detecting the version from the local `k6`. |
| `--grpc` | Send requests over gRPC; without the parameter HTTP is used. |
| `--no-build` | Use a previously built `highload-antifraud:bench` image. If there is no image, the run ends with an error. |
| `--help`, `-h` | Show the help and exit. |

## How the test environment works

- The antifraud service runs in the container `highload-antifraud-bench` from the image `highload-antifraud:bench`; with `--workers 1` it is one Uvicorn process, with a larger value Uvicorn starts the given number of worker processes. The ports `8000` (HTTP) and `50051` (gRPC) are available only inside the Docker network.
- The service is given `ANTIFRAUD_REDIS_URL` (`redis://payments-redis:6379/2`), `ANTIFRAUD_REDIS_TIMEOUT_MS`, `ANTIFRAUD_GRPC_BIND` and, if `--max-in-flight` is set, `ANTIFRAUD_MAX_IN_FLIGHT`. Uvicorn is started with `--log-level warning`, so that the measurement does not include writing a log line for every request.
- Before the series the program waits for `/healthz` to answer (and with `--grpc`, the gRPC channel too) and for all Uvicorn processes to come up; if this does not happen within 60 seconds, the run is aborted.
- The load is created by the container `highload-antifraud-bench-k6`: it runs [load/antifraud.js](../antifraud.js) and calls the antifraud service by its container name inside the Docker network. Redis (database no. 2) is cleared before every step.
- The CPU load of the antifraud service, Redis and k6 is sampled through `docker stats` once a second; the report shows the median and the peak for the step. All three containers share the cores of the Docker virtual machine.

## Results

Each run creates the directory `load/reports/antifraud-bench-<date-time>/` (format `yyyymmdd-hhmmss`). The `load/reports/` directory is excluded from Git.

| File | Contents |
|---|---|
| `table.md` | The summary table and the settings of the series. Rewritten after every step. |
| `w<processes>-r<rate>-<run>.json` | The final k6 metrics (`--summary-export`). |
| `w<processes>-r<rate>-<run>.html` | Charts of the step (the k6 web dashboard). |
| `w<processes>-r<rate>-<run>.log` | The k6 output for the step. |
| `warmup.log` | The k6 output during the warm-up. |
| `docker-build.log` | The build log of the antifraud image. |
| `antifraud-w<processes>.log`, `antifraud-last.log` | The antifraud container log at the end of a series and at the end of the run. |

### How to read `table.md`

At the top are the settings of the series: the commit, the antifraud parameters, the k6 image, the duration and the number of runs. Below are two tables: the **medians of the runs** for each "processes × rate" combination, and **every run** separately.

| Column | Meaning |
|---|---|
| Load, /s | The target (planned) rate. |
| Attempts, /s | How many requests per second k6 actually sent. |
| Decisions, /s | How many checks per second ended with an allow or deny decision. Beyond its capacity the service may answer many requests while making few decisions. |
| p50, p95, p99, ms | The latency of a decision. |
| Errors | The share of requests that failed the k6 check. |
| Not sent, /s | Iterations that k6 could not start in time (`dropped_iterations`): a sign that the service or the generator itself is overloaded. |
| 503 responses: limit / Redis | The number of 503 responses by cause: `--max-in-flight` reached / Redis timeout exceeded. |
| CPU of the antifraud service, Redis, k6 | The median for the step (in the table of runs, also the peak for the antifraud service); 100% is one core. |
| Redis keys, Redis memory, MB | The keys in database no. 2 and `used_memory` after the step. The memory is taken for the whole Redis instance, not only for database no. 2, and includes the initial value. |
| Redis bytes per check | `used_memory` divided by the number of requests in the step, without subtracting the initial value. This is a rough estimate. |
| k6 thresholds | "все выдержаны" (all met) or a list of the thresholds that were not met. |
| Criterion | "да" (yes), "нет" (no) or "N из M" (N of M) if some of the runs passed. |

**The stage 4 criterion:** p99 of at most 20 ms, fewer than 1% errors, and unsent checks below 1% of the target rate.

### What to look at

The rate in the `--rates` parameter is the planned one. Compare it with the requests actually sent and the decisions, and look at errors, unsent checks and the CPU load of all three containers. If the generator or the service is overloaded (for example, the k6 CPU is close to its limit), the result cannot be considered a reliable estimate of the antifraud service's peak performance.

Thresholds that were not met (k6 exit code `99`) are recorded as a result of the step, not as a failure of the run, so the existence of a report does not by itself mean that all thresholds were met.

## If something goes wrong

| Message or symptom | What to do |
|---|---|
| `Cannot start k6` or `Cannot tell the version of k6` | Install `k6` or give the image with `--k6-image`. |
| `Cannot start git` | Install `git` and add it to `PATH`. |
| `Run the bench inside the repository` | Run the program from a directory inside the repository: `payments-platform.slnx` must be somewhere above it. |
| `No image highload-antifraud:bench` | Run the program once without `--no-build`. |
| `docker build failed` | See `docker-build.log` in the report directory. |
| `Antifraud with N processes is not ready in 60 s` | The message says whether `/healthz` answered and how many processes came up; the details are in `docker logs highload-antifraud-bench`. |
| `k6 failed in <step>` | See `<step>.log` in the report directory. |
| Containers remain after an abnormal exit | `docker rm -f highload-antifraud-bench highload-antifraud-bench-k6`. |
