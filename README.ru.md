# payments-platform

[English](README.md) | **Русский**

[![Backend CI](https://github.com/zr-roman/Highload/actions/workflows/backend-ci.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/backend-ci.yml) [![Frontend CI](https://github.com/zr-roman/Highload/actions/workflows/frontend-ci.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/frontend-ci.yml) [![SonarQube Cloud](https://github.com/zr-roman/Highload/actions/workflows/sonar.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/sonar.yml) [![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=zr-roman_Highload&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=zr-roman_Highload) [![Coverage](https://sonarcloud.io/api/project_badges/measure?project=zr-roman_Highload&metric=coverage)](https://sonarcloud.io/summary/new_code?id=zr-roman_Highload)

[![Manifests](https://github.com/zr-roman/Highload/actions/workflows/manifests.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/manifests.yml) [![Secrets](https://github.com/zr-roman/Highload/actions/workflows/secrets.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/secrets.yml) [![Released images](https://github.com/zr-roman/Highload/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/image-scan.yml) [![Trivy image](https://github.com/zr-roman/Highload/actions/workflows/trivy-check.yml/badge.svg?branch=main)](https://github.com/zr-roman/Highload/actions/workflows/trivy-check.yml)

Платёжная платформа на микросервисах, рассчитанная на высокую нагрузку и отказы: идемпотентный приём платежей, авторизация в эмуляторе банка, проверка антифродом, двойная запись в Ledger, история платежей и вебхуки продавцам.

Архитектура выведена из [пяти экспериментов на PostgreSQL](docs/postgres-experiments.ru.md). Платформу проверяли [нагрузкой](docs/load-testing.ru.md) и учениями с отказами на одном ноутбуке: локально и в Kubernetes (k3d).

## Архитектура

```mermaid
flowchart LR
    C["клиент / k6"] -->|"POST /payments + Idempotency-Key"| P["Payments.Api (C#)"]
    P -->|HTTP| B["эмулятор банка (Go)"]
    P -->|"HTTP или gRPC"| A["антифрод (Python)"]
    P -->|"статус платежа + outbox"| PG[("БД payments")]
    P -.->|"лимит на продавца"| R[("Redis")]
    A -.->|счётчики| R
    PG -->|OutboxRelay| K{{"Kafka"}}
    K -->|"payments.captured"| L["Ledger.Service (C#)"]
    L --> LG[("БД ledger")]
    K -->|"payments.captured, payments.finalized"| H["History.Service (C#)"]
    H --> M[("MongoDB")]
    K -->|"payments.captured, payments.finalized"| W["вебхуки продавцам (Go)"]
```

Платёж записывается до вызова банка, банк и антифрод вызываются без открытой транзакции, а статус и событие в outbox меняются одной SQL-командой. Подробности — в разделах «Статусы платежа» и «Ключевые решения» ниже. Диаграмма самого первого этапа — в [docs/stage-1.ru.md](docs/stage-1.ru.md).

## Этапы

| Этап | Что добавлено | Статус | Подробности |
|---|---|---|---|
| 1 | Payments.Api и Ledger.Service: идемпотентность, transactional outbox, двойная запись пачками, проверка инвариантов | готово | [stage-1](docs/stage-1.ru.md) |
| 2 | Эмулятор банка на Go; таймауты, повторы и circuit breaker; восстановление зависших платежей | готово | [stage-2](docs/stage-2.ru.md) |
| 3 | Горячий продавец: лимитер в Redis, квоты, свой конвейер банка, ключ с солью; хаос-тесты Ledger | готово | [stage-3](docs/stage-3.ru.md) |
| 4 | Антифрод на Python, сага с отменой авторизации (void) | завершён для учебного стенда; нагрузочные критерии не подтверждены | [stage-4](docs/stage-4.ru.md) |
| 5 | История платежей в MongoDB (History.Service), восстановление и сверка | завершён для учебного стенда | [stage-5](docs/stage-5.ru.md) |
| 6 | Уведомления продавцам на Go: вебхуки с ретраями и DLQ, на событии итогового статуса из этапа 5. | завершён для учебного стенда; нагрузочные критерии не подтверждены | [stage-6](docs/stage-6.ru.md) |
| 7 | Потолок приёма платежей: микропачки в Payments.Api, параллельная запись партиций в Ledger, сквозной трейс через Kafka | завершён для учебного стенда | [stage-7](docs/stage-7.ru.md) |

Главный результат на ноутбуке (i5-8250U, 24 ГБ): приём платежей держит 2000 в секунду, медиана p99 по трём повторам — 230 мс ([отчёт, 30.12.2026](docs/load-testing.ru.md#этап-7-итоговая-серия)). До этапа 7 тот же стенд держал 750. Банк в этой серии — отдельный сервис-эмулятор, антифрод — заглушка. Колено на текущем коде не найдено: 2000 — верхняя ступень серии, но процессор на ней занят на 99 %. На 1500 p99 — 158 мс. На этапе 1, когда банк был заглушкой внутри Payments.Api, p99 на 1500 был 48 мс, а колено — между 1500 и 2000.

## Инфраструктура и эксплуатация

| Тема | Документ |
|---|---|
| Стенд в Kubernetes (k3d) | [deploy/k8s/README.ru.md](deploy/k8s/README.ru.md) |
| Выкатка через git (Argo CD); образы собирают [Backend CI](.github/workflows/backend-ci.yml) и [Frontend CI](.github/workflows/frontend-ci.yml) | [docs/gitops.ru.md](docs/gitops.ru.md) |
| Метрики, дашборды, алерты, опыты с отказом нод | [docs/observability.ru.md](docs/observability.ru.md) |
| Сетевые политики, ограничения подов, проверка образов | [docs/security.ru.md](docs/security.ru.md) |
| PostgreSQL в кластере и отказ основной базы | [docs/postgres-failover.ru.md](docs/postgres-failover.ru.md) |
| Kafka под оператором Strimzi и отказ брокера | [docs/kafka-failover.ru.md](docs/kafka-failover.ru.md) |
| Redis с Sentinel | [docs/redis.ru.md](docs/redis.ru.md) |
| React-интерфейс | [docs/frontend-scope.ru.md](docs/frontend-scope.ru.md), [frontend/README.ru.md](frontend/README.ru.md) |

## Быстрый старт

Нужны Docker Desktop, .NET 10 SDK, Go 1.26 для сервиса вебхуков (для эмулятора банка достаточно Go 1.24), Python 3.15 с [uv](https://docs.astral.sh/uv/) и PostgreSQL на порту 5433. Пароль Postgres сервисы берут из `pgpass.conf` — как его создать, см. шаг 2 в [docs/running.ru.md](docs/running.ru.md#запуск-стенда-windows-powershell). Контейнеры нужны при каждом запуске (если они уже работают, `docker compose up -d` ничего не меняет), базы создаются один раз. Каждое приложение запускается в своём окне PowerShell.

```powershell
docker compose up -d                                    # Kafka, Redis, MongoDB, дашборд телеметрии
$env:PGPORT = "5433"; psql -U postgres -f db\create-databases.sql   # базы, один раз
cd src\bank-emulator; go run .                          # эмулятор банка, порт 5300
cd src\antifraud-service; uv sync; uv run uvicorn antifraud.main:app --host 127.0.0.1 --port 5400 --workers 1
dotnet run --project src\Ledger.Service
dotnet run --project src\Payments.Api
dotnet run --project src\History.Service                # этап 5, можно не запускать
```

Первый платёж и баланс продавца. Если POST вернул 202, итог узнают через `GET /payments/{id}`. Баланс обновится чуть позже проведения, когда Ledger прочитает событие из Kafka:

```powershell
$body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
$headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
Invoke-RestMethod -Method Post -Uri http://localhost:5100/payments -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:5200/balances/merchants/42
```

Телеметрия — http://localhost:18888. Тесты — `dotnet test` (нужен запущенный Docker). Заглушки банка и антифрода, нагрузка k6, второй экземпляр Ledger и остановка стенда — в [docs/running.ru.md](docs/running.ru.md); что покрыто тестами — в [docs/testing.ru.md](docs/testing.ru.md).

## Статусы платежа

Статус платежа — это и состояние саги ([`PaymentSaga`](src/Payments.Api/Payments/PaymentSaga.cs)): каждый шаг записывается раньше, чем начнётся следующий, поэтому упавший процесс оставляет платёж там, откуда восстановление его продолжит.

```mermaid
stateDiagram-v2
    state "voided, void в банк ещё не подтверждён" as owed
    [*] --> created: POST /payments
    created --> authorized: банк одобрил
    created --> declined: банк отклонил
    created --> voided: банк уже отменил авторизацию
    created --> owed: банк о платеже не знает (восстановление)
    authorized --> captured: антифрод разрешил или fail open
    authorized --> owed: антифрод отказал
    owed --> voided: банк подтвердил, что холда нет
    captured --> [*]: payments.captured, затем Ledger
    voided --> [*]
    declined --> [*]: payments.finalized
```

- **`created` и `authorized` — платёж в работе.** Он лежит в очереди восстановления `pending_payments`, клиент получил 202 и узнаёт итог через `GET /payments/{id}`. В `created` платёж остаётся, если банк не ответил. В `authorized` — если не ответил антифрод, а платёж от 500 ₽ или его проверяет восстановление. На стенде в Kubernetes платёж, который в работе дольше 5 минут, поднимает алерт `PaymentsStuckInCreated` или `PaymentsStuckInAuthorized`.
- **Восстановление продолжает с записанного статуса.** Из `created` оно спрашивает у банка решение, а не авторизует заново; если решения нет (404), платёж становится `voided`, и только после этого в банк уходит void: авторизация, которая дойдёт до банка позже, холда не поставит. Из `authorized` оно идёт к антифроду, и тот на повторную проверку отвечает сохранённым решением. Отказ сначала записывается как `voided`, и только потом в банк уходит void, поэтому платёж с отменённой авторизацией провести нельзя. Без проверки (fail open) проводится только платёж меньше 500 ₽ (`Antifraud:FailOpenBelowAmount`) и только в запросе: в фоне клиент не ждёт.
- **`captured`, `declined` и `voided` — итоговые.** Каждый пишет событие в outbox: проведённый платёж — `PaymentCaptured` в топик `payments.captured`, отклонённый и отменённый — `PaymentFinalized` в `payments.finalized`. Ledger читает только `payments.captured`. У `declined` и `voided` деньги не двигались: холд в банке снят или не ставился. Исключение на время: у платежа, отменённого восстановлением или отклонённого антифродом, void может ещё не дойти до банка, и до ответа банка платёж остаётся в очереди восстановления.
- **`created` → `voided`** — редкий случай: авторизация не дошла до банка, и восстановление отменило платёж само, или банк ответил, что авторизацию этого платежа уже отменили. Третий случай возможен только с `PaymentStore:AsyncAuthorizedCommit` (по умолчанию выключено): антифрод отказал, а запись `authorized` пропала при падении PostgreSQL.

Все переходы. Каждый — одна SQL-команда с исходным статусом в `WHERE`: из двух одновременных переходов одного платежа выигрывает один, второй ничего не меняет. Других переходов нет, это проверяет [`PaymentTransitionTableTests`](tests/Payments.Api.Tests/Payments/PaymentTransitionTableTests.cs): каждая команда из каждого статуса.

| Что случилось | Команда `PaymentStore` | Из | В | Событие в outbox | `pending_payments` |
|---|---|---|---|---|---|
| Банк одобрил | `MarkAuthorizedAsync`, `MarkAuthorizedBatchAsync` | `created` | `authorized` | нет | остаётся |
| Антифрод разрешил или fail open | `MarkCapturedAsync`, `MarkCapturedBatchAsync` | `authorized` | `captured` | `payments.captured` | удаляется |
| Банк отклонил | `MarkDeclinedAsync` | `created` | `declined` | `payments.finalized` | удаляется |
| Банк уже отменил авторизацию | `MarkVoidedAsync` | `created`, `authorized` | `voided` | `payments.finalized` | удаляется |
| Антифрод отказал | `MarkDeniedAsync` | `created`, `authorized` | `voided` | `payments.finalized` | остаётся с `bank_void_owed` |
| Банк о платеже не знает | `MarkReversedAsync` | `created` | `voided` | `payments.finalized` | остаётся с `bank_void_owed` |

`bank_void_owed` — долг перед банком: void ещё не подтверждён. Статус при этом уже итоговый, и событие уже записано. Когда банк подтвердит, что холда нет, `SettleVoidAsync` удалит строку из очереди. После пяти неудач платёж остаётся в `voided` с долгом и ждёт ручного разбора. Отказ разомкнутого circuit breaker неудачей не считается. Долг у платежа старше 5 минут поднимает алерт `PaymentsVoidOwed`.

## Гарантии и их цена

Коротко. Как это устроено, на каких условиях проверено и какие есть исключения — в [docs/guarantees.ru.md](docs/guarantees.ru.md).

- **Двойного списания нет.** *(этап 1)* Уникальный ключ `(merchant_id, idempotency_key)` решает, кто был первым, а отпечаток тела запроса отличает повтор от ошибки клиента.
- **Без ответа банка платёж не отклоняется и не проводится вслепую.** *(этап 2)* Банк мог успеть одобрить платёж, а мог и не получить запрос, поэтому платёж остаётся в `created`, а клиент получает 202.
- **Платёж не зависает в `created` и `authorized`.** *(этапы 2 и 4)* Незавершённые платежи подбирает восстановление. Если банк и антифрод отвечают и очередь не накопилась, итоговый статус обычно появляется примерно через 40 секунд после создания платежа. Платёж, разбор которого упал пять раз, ждёт ручного разбора. Цена — клиент получает 202 и узнаёт итог через `GET /payments/{id}`.
- **Отказ антифрода не оставляет деньги покупателя под холдом.** *(этап 4)* Сага записывает `voided` и затем отменяет авторизацию в банке (void); если банк не ответил, восстановление повторяет void, а после пяти неудач платёж ждёт ручного разбора. Цена — холд держится, пока банк не ответит.
- **Событие о платеже не теряется.** *(этап 1)* Строка outbox пишется в той же команде, что и смена статуса. Relay удаляет её только после подтверждения Kafka (`acks=all`).
- **Платёж не учитывается дважды.** *(этап 1)* Повторная доставка и повторная пачка после сбоя ничего не меняют: `processed_payments` пропускает уже учтённые платежи.
- **Деньги сходятся.** *(этап 1)* `/invariants` проверяет, что проводки каждого платежа в сумме дают ноль, балансы совпадают с проводками, сумма всех балансов — ноль, у каждого обработанного платежа ровно три проводки, знаки проводок верные, нет проводок у платежа без отметки об обработке, а имена всех счетов — известного формата. Событие, которое нельзя проводить, сохраняется в `rejected_events` и поднимает алерт. Платёж, который до Ledger не дошёл, находит [сверка с Payments.Api](docs/observability.ru.md#сверка-ledger-с-paymentsapi---verify) (`--verify`).
- **На проверенных профилях нагрузки горячий продавец почти не замедляет остальных.** *(этап 3)* На 1000 платежах в секунду, из которых 90 % у одного продавца, p99 остальных был 209 мс против 202 при равномерной нагрузке, и ни одного 429 они не получили. Если Ledger пишет медленно, журнал отстаёт по всем партициям. Цена — сверх квоты клиент крупного продавца получает 429 и должен повторять по `Retry-After`.
- **История платежей в MongoDB не держит ни одной гарантии** (этап 5). Это копия, которую можно восстановить из PostgreSQL: если она отстала или потеряна, платежи принимаются и проводятся как прежде. Цена — проведённый платёж появляется в истории с отставанием: оценка p99 ниже 5 с при 5 POST/с и 10 чтениях/с. Другие нагрузки не проверены.
- **Медленная партиция Ledger не задерживает соседей.** *(этап 7)* У каждой партиции свой писатель. Когда одну партицию нарочно замедлили, прочие отставали на 7 сообщений вместо 1399 ([отчёт, 26.12.2026](docs/load-testing.ru.md#этап-7-параллельные-писатели-ledger), по одному повтору). Цена — до 40 000 незаписанных сообщений в памяти на экземпляр и пауза в чтении при ребалансировке.
- **Баланс в Ledger отстаёт от платежа**: *(этап 1)* в обычном режиме на десятки миллисекунд. Это осознанная согласованность в конечном счёте. Под перегрузкой отставание растёт, а outbox работает как буфер и разбирается после пика без потерь.

## Как читать код

1. [`src/Contracts`](src/Contracts) — событие `PaymentCaptured` и топик. Ключ сообщения — merchantId: все платежи продавца попадают в одну партицию. У крупного продавца к ключу добавлена соль из paymentId, и его платежи расходятся по всем партициям (`Topics.PaymentsCapturedKey`).
2. [`Payments.Api/Payments/PaymentEndpoints.cs`](src/Payments.Api/Payments/PaymentEndpoints.cs) — приём платежа: запись в `created`, сага, ответ 201 или 202; обработка повтора по ключу идемпотентности.
3. [`Payments.Api/Payments/PaymentSaga.cs`](src/Payments.Api/Payments/PaymentSaga.cs) — сага платежа: банк, антифрод, проводка или отмена авторизации. Один код для запроса и для восстановления (раздел «Статусы платежа»).
4. [`Payments.Api/Payments/PaymentStore.cs`](src/Payments.Api/Payments/PaymentStore.cs) — SQL платежей: вставка, переходы статусов и чтение. Пакетные команды — в [`PaymentStore.Batch.cs`](src/Payments.Api/Payments/PaymentStore.Batch.cs), очередь восстановления — в [`PaymentStore.Recovery.cs`](src/Payments.Api/Payments/PaymentStore.Recovery.cs). Каждый метод — одна команда: одно обращение к базе и одна неявная транзакция.
5. [`Payments.Api/Outbox/OutboxRelay.cs`](src/Payments.Api/Outbox/OutboxRelay.cs) — публикация в Kafka без открытой транзакции, лидер через advisory lock.
6. [`Payments.Api/Recovery/PaymentRecovery.cs`](src/Payments.Api/Recovery/PaymentRecovery.cs) — восстановление зависших платежей: продолжает сагу с записанного статуса (`PaymentSaga.ContinueAsync`) — тот же код, что у эндпоинта.
7. [`Ledger.Service/Consuming/PaymentsConsumer.cs`](src/Ledger.Service/Consuming/PaymentsConsumer.cs) и [`PartitionWriter.cs`](src/Ledger.Service/Consuming/PartitionWriter.cs) — один консьюмер и свой писатель у каждой партиции: пачки, пауза отставшей партиции, коммит смещений после записи, поведение при ребалансировке.
8. [`Ledger.Service/Ledger/LedgerWriter.cs`](src/Ledger.Service/Ledger/LedgerWriter.cs) — одна SQL-команда на пачку: дедупликация, проводки, балансы.
9. [`Ledger.Service/Ledger/LedgerQueries.cs`](src/Ledger.Service/Ledger/LedgerQueries.cs) — инварианты: деньги не появились и не исчезли.
10. [`src/Platform`](src/Platform) — телеметрия, схема БД, создание топика.

## Ключевые решения

Одиннадцать главных. Все решения с указанием места в коде — в [docs/decisions.ru.md](docs/decisions.ru.md).

| Этап | Решение | Почему |
|---|---|---|
| 1 | Платёж записывается до вызова банка | Если процесс упадёт, платёж останется в `created`, и его можно довести до конца |
| 1 | Банк и антифрод вызываются без открытой транзакции | Ждущая транзакция держит горизонт и тормозит всех (эксперимент 2) |
| 1 | Статус и outbox — одной командой | Атомарно, одно обращение к базе; событие пишется, только если статус действительно сменился |
| 1 | Один писатель на партицию, суб-счета продавцов, клиринга и комиссий на партицию | Нет очередей к горячим строкам (эксперименты 4 и 5). Баланс продавца — сумма его суб-счетов, `merchant:{id}:p{партиция}`; запрос баланса учитывает и счёт `merchant:{id}`, куда журнал писал раньше: проводки не переписываются. Суб-счета ищутся по началу id, а не по списку партиций, поэтому баланс остаётся полным, если топик увеличат |
| 7 | Партиции экземпляра Ledger пишутся параллельно, а смещения коммитит один цикл чтения | Раньше отставшая партиция задерживала все. Партиция уходит к другому экземпляру с дописанной и закоммиченной пачкой или, если пачка не успела за 2 с, с прерванной командой, а опоздавший писатель своё смещение отдать не может, поэтому назад оно не уйдёт. Проверка владения перед записью не нужна: повтор отсекает `processed_payments` |
| 3 | Ключ сообщения у крупного продавца — с солью: `merchantId:n`, где n — последний байт paymentId по модулю 8 | Партиция целиком у одного экземпляра Ledger, и второй экземпляр горячему продавцу не помогает (этап 3, шаг 7). С солью его поток делят все партиции и все экземпляры. Восемь ключей продавца попадают в восемь разных партиций: партиционер librdkafka берёт CRC32 ключа по модулю 8, а ключи отличаются только младшими тремя битами последнего байта. Цена — порядок событий продавца между партициями: журналу он не нужен, балансы — суммы. Крупный — тот, у кого своя квота, как и для отдельного конвейера банка |
| 1 | Смещения коммитятся после записи, повторы отсекает `processed_payments` | Kafka доставляет хотя бы один раз, а учитывается платёж ровно один раз |
| 2 | Без ответа банка платёж остаётся в `created`, клиент получает 202 | Банк мог успеть одобрить платёж: отказ оставил бы деньги клиента заблокированными, а проводка вслепую могла бы провести отклонённый платёж |
| 4 | Сага — оркестрация в Payments.Api, а не хореография через Kafka | Все шаги принадлежат одному платежу, и его статус сразу показывает, где сага остановилась. Банк — HTTP API, на наши события он не подпишется. Хореография понадобится для возвратов: Ledger будет делать обратные проводки по событию |
| 4 | Антифрод проверяет платёж после одобрения банком, а не до него: сознательный учебный компромисс | Так у саги есть компенсация: шаг, который уже изменил чужую систему (холд в банке), откатывается void, и на стенде видны все её ветки: отказ, void без ответа, продолжение при восстановлении. В реальных системах быстрые правила обычно стоят до банка: их отказ ничего не стоит и холда не оставляет. Проверка после авторизации там тоже бывает, для медленных проверок вроде ручного разбора или тяжёлой модели: деньги зарезервированы, а списание ждёт решения. Отсюда направление, когда в антифроде появится модель ([«Что дальше»](src/antifraud-service/README.ru.md)): правила до банка, модель после него, с той же компенсацией. Цена нынешнего порядка — в «Известных ограничениях» |
| 3 | Лимит на продавца — token bucket в Redis, общий для всех экземпляров: 200 платежей в секунду, всплеск 400; сверх лимита — 429 с `Retry-After` | Без лимита горячий продавец с 90 % из 1500 платежей в секунду поднимал p99 остальных до 758 мс, и k6 не отправлял 15 % платежей; с лимитом — 126 мс ([отчёт, этап 3](docs/load-testing.ru.md)). Скрипт Lua берёт время у Redis, а не у экземпляров. 429, а не очередь: клиент знает, когда повторить, а стенд не копит ожидающих |

## Известные ограничения

- Схема базы меняется тем же скриптом, что создаёт её при старте (`schema.sql`), без Flyway или EF Migrations: нет версий схемы и истории применённых шагов.
- Поддерживается одна валюта (RUB).
- Антифрод проверяет платёж после одобрения банком, и каждый отклонённый им платёж стоит двух вызовов банка: авторизации и void.
- Крупные продавцы задаются в конфигурации вручную: горячих продавцов система сама не находит.
- Retention Kafka на стенде — 1 час и 64 МБ на партицию: если Ledger отстанет сильнее, события удалятся непрочитанными. Таблица `processed_payments` растёт без очистки.

Полный список — [docs/limitations.ru.md](docs/limitations.ru.md), задачи на доработку — [docs/backlog.ru.md](docs/backlog.ru.md).

## Документация

| Документ | О чём |
|---|---|
| [docs/running.ru.md](docs/running.ru.md) | Полный порядок локального запуска, нагрузка, матрица этапа 3 |
| [docs/history-service.ru.md](docs/history-service.ru.md) | API истории, восстановление (`--backfill`) и сверка (`--verify`) |
| [docs/testing.ru.md](docs/testing.ru.md) | Что покрыто тестами и как они устроены |
| [docs/decisions.ru.md](docs/decisions.ru.md) | Все решения: где в коде и почему |
| [docs/guarantees.ru.md](docs/guarantees.ru.md) | Гарантии целиком: как устроены, на каких условиях проверены, чего стоят |
| [docs/limitations.ru.md](docs/limitations.ru.md), [docs/backlog.ru.md](docs/backlog.ru.md) | Ограничения и задачи на доработку |
| [docs/load-testing.ru.md](docs/load-testing.ru.md) | Нагрузочные прогоны всех этапов |
| [docs/postgres-experiments.ru.md](docs/postgres-experiments.ru.md) | Пять экспериментов на PostgreSQL |
| [docs/antifraud-grpc-plan.ru.md](docs/antifraud-grpc-plan.ru.md) | Сравнение HTTP и gRPC в антифроде |
| [docs/stage-1.ru.md](docs/stage-1.ru.md) … [stage-5.ru.md](docs/stage-5.ru.md), [stage-7.ru.md](docs/stage-7.ru.md) | Что сделано и измерено на каждом этапе; для этапов 6 и 7 — ещё и план |
| [docs/stage-6-exercises.ru.md](docs/stage-6-exercises.ru.md) | Результаты стендовых учений и команды сверки вебхуков |

Новый этап: одна строка в таблицу «Этапы» и ссылка на документ этапа. Остальное — в `docs/`.
