# Антифрод (Python)

[English](README.md) | **Русский**

Проверка платежа после авторизации в банке: пропустить или отклонить. Payments.Api вызывает его на синхронном пути платежа, поэтому главное здесь — бюджет задержки и поведение при сбоях. Отказ антифрода отменяет авторизацию в банке — это сага этапа 4.

Python 3.12, FastAPI + uvicorn, Pydantic, `redis.asyncio`; тесты — pytest, линтер — ruff, зависимости — uv.

## API

**`POST /v1/checks`**

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "merchantId": 42, "amount": 150000, "currency": "RUB", "createdAt": "2026-10-28T12:00:00Z"}
```

```json
{"paymentId": "0192f0c8-0000-7000-8000-000000000001", "decision": "allow", "score": 0.0, "reasons": [], "modelVersion": "rules-2"}
```

`decision` — `allow` или `deny`; `score` — риск от 0 до 1; `reasons` — коды сработавших правил; `modelVersion` — какие правила или модель приняли решение. Сумма — в копейках, `createdAt` — обязательно со смещением.

Крупный продавец — тот, у кого в Payments.Api своя квота лимита запросов, — приходит со своим классом и квотой:

```json
{"paymentId": "...", "merchantId": 1, "amount": 150000, "currency": "RUB", "createdAt": "2026-10-28T12:00:00Z", "merchantClass": "large", "quotaPerSecond": 1000}
```

`merchantClass` — `standard` (по умолчанию) или `large`; `quotaPerSecond` обязателен для `large` и запрещён для `standard`. Квоты хранятся только в Payments.Api, здесь они не дублируются.

Проверка идемпотентна по `paymentId`: решение хранится в Redis, и повтор получает его как есть, даже если правила теперь ответили бы иначе. Поэтому Payments.Api может безопасно повторять запрос после таймаута. Это верно, пока Redis хранит решение: после потери данных или истечения TTL правила сработают заново и могут ответить иначе. Для отказа Payments.Api на это не полагается: он записывает отказ в свою базу до void.

Ошибки — с телом `{"error": "..."}`, как у эмулятора банка:

- 400 — неверный запрос, ошибка на стороне Payments.Api;
- 503 с `{"error": "overloaded"}` — процесс уже работает над `ANTIFRAUD_MAX_IN_FLIGHT` проверками; эта отклонена сразу, без Redis. Для Payments.Api это тоже «исход неизвестен».
- 503 — Redis недоступен или не ответил за `ANTIFRAUD_REDIS_TIMEOUT_MS`. Без Redis нет ни сохранённого решения, ни счётчика, поэтому ответу доверять нельзя. Для Payments.Api это «исход неизвестен».

**`GET /healthz`** — 200 и `ok`.

## Правило частоты

Не больше N платежей одного продавца за окно, иначе `deny` с причиной `velocity`.

- **Лимит.** Обычный продавец — `ANTIFRAUD_VELOCITY_LIMIT` за `ANTIFRAUD_VELOCITY_WINDOW_SECONDS`. Крупный — квота × длина окна: правило не режет темп, который пропускает лимитер Payments.Api. Нулевой лимит отклоняет все платежи обычных продавцов — так проверяется отмена авторизации. Крупных он не касается: их лимит считается от квоты.
- **Окно** фиксированное, по `createdAt` платежа, а не по времени проверки. Платежи, которые ждали перепроверки, пока антифрод лежал, считаются в своих окнах и не сваливаются в текущее. На стыке окон пройдёт до двух лимитов — для первого правила допустимо.
- **Один платёж — одно увеличение счётчика.** Lua-скрипт за один шаг ставит платежу отметку с его номером в окне и увеличивает счётчик. Дубль, который не застал сохранённого решения, получает тот же номер и ничего не добавляет. Поэтому решение по платежу не зависит от того, сколько раз его проверили.
- **Ключи:** `af:velocity:{merchantId}:{номер окна}` — счётчик, `af:counted:{paymentId}` — отметка; живут два окна. Решение — `af:decision:{paymentId}`, живёт `ANTIFRAUD_DECISION_TTL_SECONDS`.

## Настройки

| Переменная | По умолчанию | Что делает |
|---|---|---|
| `ANTIFRAUD_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis для счётчиков и сохранённых решений |
| `ANTIFRAUD_VELOCITY_LIMIT` | 100 | не больше стольких платежей одного обычного продавца… |
| `ANTIFRAUD_VELOCITY_WINDOW_SECONDS` | 60 | …за такое окно |
| `ANTIFRAUD_DECISION_TTL_SECONDS` | 86400 | сколько хранится решение для повторов |
| `ANTIFRAUD_MAX_IN_FLIGHT` | 8 | сколько проверок процесс берёт одновременно; следующая получает 503 сразу. 0 — без лимита. Без него перегруженный процесс берёт всё, проверки выходят за таймаут Redis, и решений становится почти ноль ([docs/load-testing.ru.md](../../docs/load-testing.ru.md), «Обвал за пределом мощности») |
| `ANTIFRAUD_REDIS_TIMEOUT_MS` | 20 | Redis, не ответивший за это время, считается недоступным: ответ 503. Таймаут одной попытки Payments.Api — 50 мс локально и 150 мс в кластере k3d |
| `ANTIFRAUD_DENY_MERCHANTS` | пусто | диапазон продавцов `FROM-TO` (включительно), которых проверка всегда отклоняет с причиной `test_merchant`; пусто — такого нет. В k3d диапазон `9900000000-9999999999` закреплён за smoke: банк одобряет платёж, а сага отменяет авторизацию и получает `voided` |

Неверное значение — сервис не стартует.

На Windows таймаут Redis в 20 мс даёт ложные 503 даже без нагрузки: таймауты `asyncio` там огрубляются часами с шагом около 15,6 мс. Для локальных замеров ставьте `ANTIFRAUD_REDIS_TIMEOUT_MS=500` ([docs/load-testing.ru.md](../../docs/load-testing.ru.md), «Этап 4: антифрод, первый замер»).

## Запуск

Один раз — uv (он же поставит Python 3.12):

```powershell
winget install --id=astral-sh.uv -e
```

Redis поднимается вместе с Kafka: `docker compose up -d` в корне репозитория.

```powershell
cd src\antifraud-service
uv sync
uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 4
```

`--workers` — несколько процессов: из-за GIL один процесс Python занимает одно ядро.

Проверка:

```powershell
$body = '{"paymentId":"0192f0c8-0000-7000-8000-000000000001","merchantId":42,"amount":150000,"currency":"RUB","createdAt":"2026-10-28T12:00:00Z"}'
Invoke-RestMethod -Method Post -Uri http://localhost:5400/v1/checks -ContentType "application/json" -Body $body
```

### Проверка по gRPC

Для сравнения транспортов запустите антифрод с двумя портами. В PowerShell из корня репозитория:

```powershell
cd src\antifraud-service
uv sync --locked
$env:ANTIFRAUD_GRPC_BIND = "127.0.0.1:5401"
uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
```

В другом окне из корня репозитория запустите Payments.Api:

```powershell
$env:Antifraud__Mode = "Grpc"
dotnet run --project src\Payments.Api
```

Оба транспорта используют один Redis, одни правила и общий лимит одновременных проверок. Для сравнения с HTTP задайте
`$env:Antifraud__Mode = "Http"` и перезапустите только Payments.Api. `Http` — режим по умолчанию. Адрес gRPC задаётся
через `Antifraud__GrpcAddress` (локально `http://localhost:5401`, в Kubernetes `http://antifraud:5401`).
Для проверки через `POST /payments` запускайте банк и остальной стенд как в [docs/running.ru.md](../../docs/running.ru.md). Используйте новый
`Idempotency-Key` для каждого нового платежа. Метрика `payments.antifraud.decisions` показывает исход проверки.

Контракт — [antifraud_v1.proto](antifraud/antifraud_v1.proto), метод `highload.antifraud.v1.Antifraud/CheckPayment`.
Оба решения, `allow` и `deny`, приходят с успешным статусом RPC. Ошибка входных данных даёт `INVALID_ARGUMENT`,
отказ Redis — `UNAVAILABLE`, перегрузка — `RESOURCE_EXHAUSTED`. Повтор использует тот же `paymentId`.

## Тесты и линтер

```powershell
uv run pytest
uv run ruff check .
uv run ruff format .
```

Тестам не нужен запущенный Redis: вместо него — fakeredis, Redis в памяти с тем же API. Lua-скрипты он выполняет через lupa — её ставит `fakeredis[lua]` из dev-зависимостей.

## Телеметрия

Если задан `OTEL_EXPORTER_OTLP_ENDPOINT`, каждый процесс отправляет метрики и спаны по OTLP/gRPC. Без этой переменной экспорт выключен. В Kubernetes адрес коллектора и имя сервиса заданы в Deployment, имя пода передаётся как `service.instance.id`. Для локального запуска рядом с Compose dashboard в PowerShell:

```powershell
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://localhost:4317"
$env:OTEL_SERVICE_NAME = "antifraud"
```

`antifraud.checks` считает входящие проверки, а гистограмма `antifraud.check.duration` записывает их длительность в миллисекундах, обе — по транспорту и исходу обработки; `antifraud.decisions` — возвращённые решения `allow` и `deny`, `antifraud.failures` — перегрузку и ошибки Redis. Метки не содержат ID платежей и продавцов. Счётчики учитывают вызовы, включая повторы одного платежа. Спан `antifraud.check` наследует W3C `traceparent` из HTTP или gRPC, а вложенные спаны `redis.decision.get`, `redis.decision.set` и `redis.velocity` показывают время Redis. `/healthz` не создаёт спан проверки. Корневые трассы выбираются с вероятностью `OTEL_TRACES_SAMPLER_ARG` (по умолчанию 0,01); решение родительской трассы сохраняется. При недоступности коллектора проверки продолжают работать, однако телеметрия может потеряться.

Счётчик `antifraud.redis.errors` (в Prometheus `antifraud_redis_errors_total`) уточняет ошибки Redis по меткам `transport` (`http`, `grpc`), `operation` (`decision_get`, `decision_set`, `velocity`) и `error_type` (`timeout`, `connection`, `response`, `other`). Он дополняет, а не заменяет `antifraud.failures`: одну ошибку можно увидеть в обоих счётчиках, их нельзя складывать. Сообщения исключений, адреса и ключи Redis в метки не попадают. Тип `timeout` включает как таймаут подключения, так и таймаут чтения; операция обозначает этап проверки, а не обязательно точную команду Redis или фазу сетевого соединения. Для `velocity` внутрь одного этапа входят выполнение и возможная загрузка Lua-скрипта.

Например, после развёртывания нового образа распределение ошибок за пять минут можно посмотреть в Prometheus:

```promql
sum by (transport, operation, error_type) (increase(antifraud_redis_errors_total[5m]))
```

Отсутствие серии до первой ошибки не означает отсутствие телеметрии: отдельно проверяйте поступление `antifraud_checks_total`. Новая серия появляется только после первой ошибки; если первый экспорт уже содержит несколько ошибок, `increase` не увидит их до первой сохранённой точки и может показать ноль. Для новой серии дополнительно смотрите абсолютное значение `antifraud_redis_errors_total` и время первого появления. Абсолютный счётчик действует с запуска процесса, а не за выбранный интервал; при перезапусках и задержках экспорта его нельзя без проверки считать точным числом ошибок прогона.

В Aspire Dashboard откройте `http://localhost:18888`, раздел Metrics, источник `antifraud`; в Traces найдите `antifraud.check` или идентификатор родительского запроса. На Kubernetes-стенде данные также проходят через существующий OpenTelemetry Collector в Prometheus. Сбор и влияние телеметрии на нагрузку зависят от конфигурации стенда и требуют отдельного измерения.

## Структура

- `antifraud/main.py` — приложение FastAPI, маршруты, Redis и настройки на старте процесса, ответы 400 и 503.
- `antifraud/models.py` — контракт: запрос и ответ, JSON в camelCase.
- `antifraud/checker.py` — решение по платежу: идемпотентность по `paymentId` и правила.
- `antifraud/velocity.py` — правило частоты: лимит по классу продавца, окно, Lua-скрипт счётчика.
- `antifraud/features.py` — признаки платежа, общие для сервиса и обучения модели.
- `antifraud/settings.py` — настройки из переменных окружения.
- `tests/conftest.py` — общие фикстуры: настройки, Redis в памяти, приложение с подменённым Redis.
- `tests/test_api.py` — контракт через HTTP: ответ в camelCase, повтор, 400 на неверный запрос, 503 без Redis.
- `tests/test_checker.py` — идемпотентность: повтор, одновременные дубли, срок хранения решения.
- `tests/test_velocity.py` — правило частоты: лимиты обычного и крупного продавца, дубли, окна.
- `tests/test_settings.py` — значения по умолчанию и отказ стартовать с неверными.

## Что дальше

1. Замер k6: p99 не больше 20 мс при 1000 RPS.
2. Сравнить нагрузку с телеметрией и без неё, проверить данные в Prometheus после выкатки.
3. Модель поверх правил — отдельным этапом.
