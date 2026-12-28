# Running the platform locally (Windows, PowerShell)

**English** | [Русский](running.ru.md)

The full local startup procedure. The short version is in the [README](../README.md#quick-start).

You need Docker Desktop, the .NET 10 SDK, Go 1.25 for the webhook service (Go 1.24 is enough for the bank emulator), Python 3.12 with [uv](https://docs.astral.sh/uv/), and PostgreSQL on port 5433. For load runs you need k6: `winget install k6 --source winget`.

1. **Kafka, Redis, MongoDB and the dashboard:**
   ```powershell
   docker compose up -d
   ```
   MongoDB (`127.0.0.1:27017`, without a password, like Kafka and Redis in compose) stores the payment history of stage 5: History.Service writes it from Kafka events and serves a merchant's payment list from it. The WiredTiger cache is limited to half a gigabyte so that MongoDB does not take the memory of the Docker virtual machine away from Kafka and the rest of the platform. The data is in the `mongo-data` volume and survives `docker compose down`; to delete it, run `docker compose down -v`.
2. **The Postgres password** (once). There is no password in the repository: the services, like `psql`, take it from the standard PostgreSQL password file. Npgsql reads this file by itself if the connection string has no password.
   ```powershell
   New-Item -ItemType Directory -Force "$env:APPDATA\postgresql" | Out-Null
   notepad "$env:APPDATA\postgresql\pgpass.conf"
   ```
   The file has one line with the host, port, database (`*` means any), user and password: `localhost:5433:*:postgres:your_password`. A colon and `\` inside the password are escaped with a backslash.
3. **Databases** (once):
   ```powershell
   $env:PGPORT = "5433"
   psql -U postgres -f db\create-databases.sql
   ```
4. **The bank emulator and the antifraud service**, each in a separate window:
   ```powershell
   cd src\bank-emulator
   go run .
   ```
   Payments.Api calls it over HTTP on port 5300. Without the emulator payments are not captured: the bank does not answer, and every payment gets a 202 response and stays in `created` (step 6). Once the emulator is started, recovery will ask it for the outcome and cancel these payments (`voided`): the bank does not know about them. An in-process bank stub, as at stage 1, is enabled with the variable `$env:Acquirer__Mode = "Fake"` before starting Payments.Api. The stub does not store decisions, so in this mode recovery cancels stuck payments. The bank's delay and failures are configured with the `BANK_*` variables, see the [emulator's README](../src/bank-emulator/README.md).
   ```powershell
   cd src\antifraud-service
   uv sync
   uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
   ```
   By default Payments.Api calls the antifraud service over HTTP/JSON. To check gRPC with the same rules and Redis, see [running both transports](../src/antifraud-service/README.md#checking-over-grpc).

   The antifraud service listens on port 5400 and keeps its counters and decisions in the Redis from `docker compose`. One process is enough locally, and with several (`--workers`) uvicorn on Windows keeps restarting them with WinError 10022. If the antifraud service is unavailable, a payment under 500 ₽ is captured without a check (fail open), while a payment of 500 ₽ or more gets a 202 and stays in `authorized` until recovery can get a decision. In the meantime recovery writes `Antifraud unavailable` to its log. An in-process antifraud stub is enabled with the variable `$env:Antifraud__Mode = "Fake"` before starting Payments.Api: it allows all payments, and with `$env:Antifraud__DenyRatePercent = "10"` it denies 10%. For the denied ones the saga cancels the authorization at the bank, and the payment gets the status `voided`.
5. **The services**, in three windows:
   ```powershell
   dotnet run --project src\Ledger.Service
   dotnet run --project src\Payments.Api
   dotnet run --project src\History.Service
   ```
   The services create the tables and indexes themselves at startup. The Kafka topics are created by Ledger.Service at startup and by Payments.Api before it publishes its first event. History.Service (port 5500, stage 5) reads `payments.captured` and `payments.finalized` in its own `history` group and writes the payment history to the MongoDB from `docker compose`; its readiness endpoint is `/health/ready`, which checks MongoDB. Without it, payments and the journal work as before: the history simply falls behind and catches up from Kafka once the service is started.

   A merchant's payment history, restore (`--backfill`) and reconciliation (`--verify`) are described in [docs/history-service.md](history-service.md).

6. **A payment:**
   ```powershell
   $body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
   $headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
   Invoke-RestMethod -Method Post -Uri http://localhost:5100/payments -Headers $headers -ContentType "application/json" -Body $body
   Invoke-RestMethod http://localhost:5200/balances/merchants/42
   Invoke-RestMethod http://localhost:5200/invariants
   ```
   Repeat the POST with the same `$headers`: the same payment comes back and there is no second charge. With the same key and a different amount the response is 422.

   If the bank did not answer in time, the response is `202 Accepted` with the status `created` and a `Location` header: there is no decision yet. A retry with the same key while there is no decision also gets a 202, and the final status is shown by `GET /payments/{id}`. In 30–40 seconds background recovery will ask the bank for the outcome and capture or decline the payment (the `Recovery` section in `appsettings.json`). If the bank approved but the antifraud service did not answer, a payment of 500 ₽ or more also gets a 202, but with the status `authorized`: recovery will ask the antifraud service again and capture the payment or cancel the authorization.
7. **Telemetry:** http://localhost:18888 shows request traces together with the SQL commands, the `payments.*` and `ledger.*` metrics, and the logs.

   The Ledger lag and saga metrics, and the command for checking the lag at the broker, are in [docs/observability.md](observability.md#metrics-and-lag-in-the-local-cluster).
8. **Load.** For measurements, run Payments.Api and Ledger.Service in Release and with 1% trace sampling, each in its own window. In the window of Payments.Api:
   ```powershell
   $env:OTEL_TRACES_SAMPLER = "parentbased_traceidratio"
   $env:OTEL_TRACES_SAMPLER_ARG = "0.01"
   dotnet run -c Release --project src\Payments.Api
   ```

   In the window of Ledger.Service, set the same two variables and run `dotnet run -c Release --project src\Ledger.Service`.
   A trace for every request means thousands of spans per second, and the dashboard receives them on the same laptop, taking processor time away from the services. Sampling does not affect the metrics: they still include all requests. Then the run:
   ```powershell
   mkdir load\reports -Force | Out-Null
   $env:K6_WEB_DASHBOARD = "true"                              # charts during the run: http://localhost:5665 (k6 will not exit while the tab is open)
   $env:K6_WEB_DASHBOARD_EXPORT = "load\reports\rate-200.html" # the same charts in an HTML file after the run
   k6 run -e RATE=200 -e DURATION=60s load\payments.js
   ```
   To run the steps one after another, checking the invariants and the lag of the `ledger` group after each: `powershell -ExecutionPolicy Bypass -File load\ladder.ps1` (for your own steps, `-Rates "2000,2500,3000"`).

   A hot merchant (stage 3): `k6 run -e RATE=1000 -e HOT_SHARE=0.5 -e MERCHANTS=50 load\payments.js` sends half of the payments to merchant 1 (`HOT_MERCHANT`), while the other 49 share the second half equally; in `ladder.ps1` the same is `-HotShare 0.5 -Merchants 50`. Requests are tagged `merchant:hot` and `merchant:other`, and the thresholds are set on `other`: the run checks whether the hot merchant disturbs the rest. A 429 from the limiter is an expected response in any run, not a failure: `http_req_failed` does not count it, and a separate `rate_limited` counter does.

   The stage 3 matrix, six runs with and without a hot merchant, each twice for 120 seconds, with one command. First stop any Payments.Api, Ledger.Service and bank emulator you started by hand: the matrix starts its own on ports 5100, 5200 and 5300. **The `--fresh` option deletes data**: it truncates the tables of the payments and ledger databases and deletes both payment topics.
   ```powershell
   dotnet run --project load\Matrix -c Release
   ```
   Only Postgres and the `docker compose up -d` containers (Kafka, Redis, the dashboard) are needed in advance. The matrix starts the bank emulator and both services itself, in Release, with 1% trace sampling and metrics once a second, and restarts Payments.Api before the run without the limiter. The antifraud service in the matrix is an in-process stub (`Antifraud__Mode=Fake`, which allows all payments): the matrix measures the payment path and stays comparable with the matrices made before the saga, while the antifraud service is measured by its own benchmark, `load\AntifraudBench` ([report](load-testing.md)). The matrix does not pass the window's own settings on to the processes it starts (`Acquirer__Mode` and other `Section__Key` variables, `BANK_*`, `OTEL_*`, `K6_*`), so a setting left over from an earlier experiment does not affect the measurement. Each run starts when the outbox is empty and the lag of all partitions is 0; during the run the matrix samples the outbox age and the lag per partition once a second, and after the run it checks `/invariants`. The result is `load\reports\matrix-<time>\table.md`: the median of the runs, every run, and the time of the runs for the dashboard, together with the k6 results, HTML reports, per-second samples and service logs. Everything together takes about 50 minutes; individual runs are `-- --runs 3,6 --repeats 1`, and the other parameters are in `-- --help`. With `-- --fresh` the matrix clears the payments and ledger databases before starting and deletes the `payments.captured` and `payments.finalized` topics together with the Ledger group: the `/invariants` check and the search for stuck payments in `PaymentRecovery` slow down as the tables grow, so only matrices with the same starting point are comparable. With `-- --instances 2` the matrix starts two Payments.Api instances, on ports 5100 and 5101, and k6 sends them requests in turn; with `-- --redis-pause 10`, in the middle of each run all Redis commands wait for 10 seconds (`CLIENT PAUSE`), as with a hung Redis; with `-- --bank-fails-hot` the emulator answers 500 to every authorization of the hot merchant and serves the others as usual (`BANK_ERROR_MERCHANT`); with `-- --ledgers 2` it starts a second Ledger instance on port 5201, and Kafka splits the partitions between them; with `-- --ledger-batch 1` the Ledger writes every payment with a separate SQL command (`Consumer:BatchSize`). The matrix itself checks the priority of the Docker process (next paragraph).

   Before a run, check the priority of the Docker process that carries the Kafka traffic: it must be `Normal`. In efficiency mode Windows sets it to `Idle`, and under load the relay nearly stops ([report](load-testing.md#the-asynchronous-part-why-the-journal-lags)):
   ```powershell
   Get-Process -Id (Get-NetTCPConnection -LocalPort 9092 -State Listen).OwningProcess | Select-Object Id, ProcessName, PriorityClass
   ```

   Raise `RATE` until p95/p99, errors or `dropped_iterations` grow: that is the "knee" of the system. `dropped_iterations` are payments that k6 did not send because all of its virtual users were waiting for a response: above 1% the run does not count. After the run `/invariants` must return `"ok": true`.
9. **A second Ledger instance:**
   ```powershell
   dotnet run --project src\Ledger.Service -- --urls http://localhost:5201
   ```
   Kafka will split the 8 partitions between the instances; this is visible in the `Assigned partitions` log lines and in the `CONSUMER-ID` column of the command from [observability.md](observability.md#metrics-and-lag-in-the-local-cluster).

To stop: Ctrl+C in the windows of the services and the emulator, then `docker compose down`. This deletes the Kafka data, which is fine for local use; the MongoDB history stays in the `mongo-data` volume.
