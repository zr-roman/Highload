# Запуск стенда (Windows, PowerShell)

[English](running.md) | **Русский**

Полный порядок локального запуска. Короткая версия — в [README](../README.ru.md#быстрый-старт).

Нужны Docker Desktop, .NET 10 SDK, Go 1.25 для вебхук-сервиса (для эмулятора банка достаточно Go 1.24), Python 3.12 с [uv](https://docs.astral.sh/uv/) и PostgreSQL на порту 5433. Для нагрузки — k6: `winget install k6 --source winget`.

1. **Kafka, Redis, MongoDB и дашборд:**
   ```powershell
   docker compose up -d
   ```
   MongoDB (`127.0.0.1:27017`, без пароля, как Kafka и Redis в compose) хранит историю платежей этапа 5: её пишет History.Service из событий Kafka и отдаёт по ней список платежей продавца. Кэш WiredTiger ограничен половиной гигабайта, чтобы MongoDB не забирала память виртуальной машины Docker у Kafka и остального стенда. Данные лежат в томе `mongo-data` и переживают `docker compose down`; удалить их — `docker compose down -v`.
2. **Пароль Postgres** (один раз). В репозитории пароля нет: сервисы, как и `psql`, берут его из стандартного файла паролей PostgreSQL. Npgsql читает этот файл сам, если пароль не указан в строке подключения.
   ```powershell
   New-Item -ItemType Directory -Force "$env:APPDATA\postgresql" | Out-Null
   notepad "$env:APPDATA\postgresql\pgpass.conf"
   ```
   В файле одна строка — хост, порт, база (`*` — любая), пользователь и пароль: `localhost:5433:*:postgres:твой_пароль`. Двоеточие и `\` внутри пароля экранируются обратным слешем.
3. **Базы данных** (один раз):
   ```powershell
   $env:PGPORT = "5433"
   psql -U postgres -f db\create-databases.sql
   ```
4. **Эмулятор банка и антифрод** — каждый в отдельном окне:
   ```powershell
   cd src\bank-emulator
   go run .
   ```
   Payments.Api ходит в него по HTTP на порт 5300. Без эмулятора платежи не проводятся: банк не отвечает, и каждый платёж получает ответ 202 и остаётся в `created` (шаг 6). После запуска эмулятора восстановление спросит у него исход и отменит эти платежи (`voided`): банк о них не знает. Заглушка банка внутри процесса, как на этапе 1, включается переменной `$env:Acquirer__Mode = "Fake"` перед запуском Payments.Api. Заглушка не хранит решений, поэтому в этом режиме восстановление отменяет зависшие платежи. Задержка и отказы банка настраиваются переменными `BANK_*`, см. [README эмулятора](../src/bank-emulator/README.ru.md).
   ```powershell
   cd src\antifraud-service
   uv sync
   uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
   ```
   По умолчанию Payments.Api вызывает антифрод по HTTP/JSON. Для проверки gRPC на тех же правилах и Redis см. [запуск обоих транспортов](../src/antifraud-service/README.ru.md#проверка-по-grpc).

   Антифрод слушает порт 5400, счётчики и решения держит в Redis из `docker compose`. Одного процесса для стенда хватает, а с несколькими (`--workers`) на Windows uvicorn перезапускает их с WinError 10022. Без антифрода сага не получает решения: платёж меньше 500 ₽ проводится без проверки (fail open), а платёж от 500 ₽ получает 202, ждёт в `authorized`, и восстановление ждёт антифрод — в его логе `Antifraud unavailable`. Заглушка антифрода внутри процесса включается переменной `$env:Antifraud__Mode = "Fake"` перед запуском Payments.Api: она разрешает все платежи, а с `$env:Antifraud__DenyRatePercent = "10"` отклоняет 10 %. У отклонённых сага отменяет авторизацию в банке, и платёж получает статус `voided`.
5. **Сервисы** — в трёх окнах:
   ```powershell
   dotnet run --project src\Ledger.Service
   dotnet run --project src\Payments.Api
   dotnet run --project src\History.Service
   ```
   Таблицы и индексы сервисы создают сами при старте. Топики Kafka создают Ledger.Service при старте и Payments.Api перед первой отправкой события. History.Service (порт 5500, этап 5) читает `payments.captured` и `payments.finalized` своей группой `history` и пишет историю платежей в MongoDB из `docker compose`; его готовность — `/health/ready`, она проверяет MongoDB. Без него платежи и журнал работают как прежде: история просто отстаёт, а после его старта догоняет из Kafka.

   История платежей продавца, восстановление (`--backfill`) и сверка (`--verify`) — в [docs/history-service.ru.md](history-service.ru.md).

6. **Платёж:**
   ```powershell
   $body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
   $headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
   Invoke-RestMethod -Method Post -Uri http://localhost:5100/payments -Headers $headers -ContentType "application/json" -Body $body
   Invoke-RestMethod http://localhost:5200/balances/merchants/42
   Invoke-RestMethod http://localhost:5200/invariants
   ```
   Повтори POST с теми же `$headers` — вернётся тот же платёж, второго списания не будет. С тем же ключом и другой суммой — ответ 422.

   Если банк не ответил вовремя, ответ — `202 Accepted` со статусом `created` и заголовком `Location`: решения пока нет. Повтор с тем же ключом, пока решения нет, тоже получает 202, а итоговый статус показывает `GET /payments/{id}`. Через 30–40 секунд фоновое восстановление спросит у банка исход и проведёт или отклонит платёж (секция `Recovery` в `appsettings.json`). Если банк одобрил, а антифрод не ответил, платёж от 500 ₽ тоже получает 202, но со статусом `authorized`: восстановление спросит антифрод ещё раз и проведёт платёж или отменит авторизацию.
7. **Телеметрия:** http://localhost:18888 — трейсы запросов вместе с SQL-командами, метрики `payments.*` и `ledger.*`, логи.

   Метрики отставания Ledger и саги и команда проверки lag по брокеру — в [docs/observability.ru.md](observability.ru.md#метрики-и-отставание-на-локальном-стенде).
8. **Нагрузка.** Для замеров запускай Payments.Api и Ledger.Service в Release и с выборкой трейсов 1%, каждый в своём окне. В окне Payments.Api:
   ```powershell
   $env:OTEL_TRACES_SAMPLER = "parentbased_traceidratio"
   $env:OTEL_TRACES_SAMPLER_ARG = "0.01"
   dotnet run -c Release --project src\Payments.Api
   ```

   В окне Ledger.Service задай те же две переменные и запусти `dotnet run -c Release --project src\Ledger.Service`.
   Трейс на каждый запрос — это тысячи спанов в секунду, и дашборд принимает их на том же ноутбуке, отнимая процессор у сервисов. Метрики выборка не затрагивает: в них по-прежнему все запросы. Затем прогон:
   ```powershell
   mkdir load\reports -Force | Out-Null
   $env:K6_WEB_DASHBOARD = "true"                              # графики по ходу прогона: http://localhost:5665 (пока вкладка открыта, k6 не завершится)
   $env:K6_WEB_DASHBOARD_EXPORT = "load\reports\rate-200.html" # они же в HTML-файле после прогона
   k6 run -e RATE=200 -e DURATION=60s load\payments.js
   ```
   Ступени подряд, с проверкой инвариантов и lag группы `ledger` после каждой: `powershell -ExecutionPolicy Bypass -File load\ladder.ps1` (свои ступени — `-Rates "2000,2500,3000"`).

   Горячий продавец (этап 3): `k6 run -e RATE=1000 -e HOT_SHARE=0.5 -e MERCHANTS=50 load\payments.js` — половина платежей идёт продавцу 1 (`HOT_MERCHANT`), вторую половину поровну делят остальные 49; в `ladder.ps1` то же самое — `-HotShare 0.5 -Merchants 50`. Запросы помечены `merchant:hot` и `merchant:other`, и пороги стоят на `other`: прогон проверяет, не мешает ли горячий продавец остальным. Ответ 429 от лимитера в любом прогоне — ожидаемый, а не сбой: `http_req_failed` его не считает, а считает отдельный счётчик `rate_limited`.

   Матрица этапа 3 — шесть прогонов с горячим продавцом и без, каждый дважды по 120 секунд, — одной командой. Сначала останови Payments.Api, Ledger.Service и эмулятор банка, запущенные вручную: матрица поднимает свои на портах 5100, 5200 и 5300. **Параметр `--fresh` удаляет данные**: очищает таблицы баз payments и ledger и удаляет оба топика платежей.
   ```powershell
   dotnet run --project load\Matrix -c Release
   ```
   Заранее нужны только Postgres и контейнеры `docker compose up -d` — Kafka, Redis, дашборд. Эмулятор банка и оба сервиса матрица запускает сама — в Release, с выборкой трейсов 1 % и метриками раз в секунду, — а перед прогоном без лимитера перезапускает Payments.Api. Антифрод в матрице — заглушка внутри процесса (`Antifraud__Mode=Fake`, разрешает все платежи): матрица меряет путь платежа и остаётся сравнимой с матрицами до саги, а сервис антифрода меряет свой стенд, `load\AntifraudBench` ([отчёт](load-testing.ru.md)). Переменные стенда из окна (`Acquirer__Mode` и другие `Секция__Ключ`, `BANK_*`, `OTEL_*`, `K6_*`) процессы стенда не получают: эксперимент, забытый в окне, не попадёт в замер. Каждый прогон начинается, когда outbox пуст и lag всех партиций равен 0; во время прогона матрица раз в секунду замеряет возраст outbox и lag по партициям, после — проверяет `/invariants`. Итог — `load\reports\matrix-<время>\table.md`: медиана повторов, каждый повтор и время повторов для дашборда, а рядом итоги k6, HTML-отчёты, замеры по секундам и логи сервисов. Всё вместе — около 50 минут; отдельные прогоны — `-- --runs 3,6 --repeats 1`, остальные параметры — `-- --help`. С `-- --fresh` матрица перед стартом очищает базы payments и ledger и удаляет топики `payments.captured` и `payments.finalized` с группой Ledger: проверка `/invariants` и поиск зависших платежей в `PaymentRecovery` замедляются с ростом таблиц, поэтому сравнимы только матрицы с одинаковой стартовой точки. С `-- --instances 2` матрица запускает два экземпляра Payments.Api, на портах 5100 и 5101, и k6 шлёт им запросы по очереди; с `-- --redis-pause 10` в середине каждого повтора все команды к Redis 10 секунд ждут (`CLIENT PAUSE`), как у зависшего Redis; с `-- --bank-fails-hot` эмулятор отвечает 500 на каждую авторизацию горячего продавца, а остальных обслуживает как обычно (`BANK_ERROR_MERCHANT`); с `-- --ledgers 2` запускает второй экземпляр Ledger на порту 5201, и Kafka делит партиции между ними; с `-- --ledger-batch 1` Ledger пишет каждый платёж отдельной SQL-командой (`Consumer:BatchSize`). Приоритет процесса Docker (следующий абзац) матрица проверяет сама.

   Перед прогоном проверь приоритет процесса Docker, через который идёт трафик Kafka, — должен быть `Normal`. В режиме эффективности Windows ставит ему `Idle`, и под нагрузкой relay почти останавливается ([отчёт](load-testing.ru.md#асинхронная-часть-почему-отстаёт-журнал)):
   ```powershell
   Get-Process -Id (Get-NetTCPConnection -LocalPort 9092 -State Listen).OwningProcess | Select-Object Id, ProcessName, PriorityClass
   ```

   Поднимай `RATE`, пока не вырастут p95/p99, ошибки или `dropped_iterations`, — это «колено» стенда. `dropped_iterations` — платежи, которые k6 не отправил, потому что все его виртуальные пользователи ждали ответа: больше 1% — прогон не засчитывается. После прогона `/invariants` должен вернуть `"ok": true`.
9. **Второй экземпляр Ledger:**
   ```powershell
   dotnet run --project src\Ledger.Service -- --urls http://localhost:5201
   ```
   Kafka разделит 8 партиций между экземплярами — это видно в логах по строкам `Assigned partitions` и в колонке `CONSUMER-ID` команды из [observability.ru.md](observability.ru.md#метрики-и-отставание-на-локальном-стенде).

Остановка: Ctrl+C в окнах сервисов и эмулятора, затем `docker compose down`. Данные Kafka при этом удаляются — для стенда это нормально; история в MongoDB остаётся в томе `mongo-data`.
