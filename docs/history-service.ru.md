# History.Service: история платежей, восстановление и сверка

[English](history-service.md) | **Русский**

Этап 5: функциональный объём готов для учебного стенда, нагрузочные проверки открыты. Сервис читает `payments.captured` и `payments.finalized` своей группой `history` и пишет историю платежей в MongoDB. Запуск — [docs/running.ru.md](running.ru.md), шаг 5; что сделано и что измерено на этапе — [stage-5.ru.md](stage-5.ru.md).

## API

История продавца доступна напрямую в History.Service через `GET /merchants/{merchantId}/payments`. Сервис хранит итоговые статусы `captured`, `declined` и `voided`. Фильтры `created` и `authorized` дают пустую страницу. Записи появляются после обработки события Kafka, поэтому недавно завершённый платёж может появиться с задержкой.

Параметры запроса — `from` (включительно), `to` (исключительно), `status`, `limit` от 1 до 100 (по умолчанию 50) и `cursor`. Результаты отсортированы по времени создания и ID от новых к старым. Для следующей страницы передайте `nextCursor` из предыдущего ответа с теми же фильтрами. Последняя страница содержит `nextCursor: null`.

```powershell
Invoke-RestMethod 'http://localhost:5500/merchants/42/payments?status=captured&limit=2'
Invoke-RestMethod 'http://localhost:5500/merchants/42/payments?from=2026-01-01T00:00:00Z&to=2027-01-01T00:00:00Z&limit=2'
```

Пример ответа:

```json
{
  "items": [
    { "id": "0193a0a0-0000-7000-8000-000000000001", "merchantId": 42, "amount": 150000, "currency": "RUB", "fee": 3000, "status": "captured", "createdAt": "2026-01-01T12:00:00Z" }
  ],
  "nextCursor": null
}
```

При неверных параметрах возвращается HTTP 400, при недоступности MongoDB — HTTP 503. Проверить сервис и его тесты можно командами `dotnet run --project src/History.Service` и `dotnet test --project tests/History.Service.Tests`. Для тестов нужен запущенный Docker.

Значение вне границ останавливает сервис при старте:

| Настройка | По умолчанию | Допустимо |
|---|---|---|
| `History:Database` | `history` | не пустая |
| `Consumer:GroupId` | `history` | не пустой |
| `Consumer:BatchSize` | 500 | от 1 |
| `Consumer:MaxBatchDelayMs` | 50 | от 1 до 1000; при 0 каждое сообщение писалось бы отдельно |
| `Consumer:RetryDelayMs` | 1000 | от 100 до 60000; более короткая пауза — горячий цикл, пока MongoDB отказывает в записи |

## Восстановление истории (`--backfill`)

При потере данных MongoDB историю можно восстановить из PostgreSQL отдельным запуском History.Service с аргументом `--backfill`. Для локального запуска задайте переменные окружения `ConnectionStrings__Payments` и `ConnectionStrings__History`, затем выполните:

```powershell
dotnet run --project src/History.Service -- --backfill
```

`History__Database` задаёт базу MongoDB, по умолчанию `history`; пустое значение — ошибка, здесь и в `--verify`. Команда читает итоговые платежи пакетами по 500 из согласованного снимка PostgreSQL и записывает документы по ID с upsert. Повторный запуск после ошибки безопасен и начинает чтение заново. Существующий потребитель Kafka может работать одновременно: для итогового платежа событие и строка PostgreSQL содержат одни и те же данные.

В снимок попадают платежи с итоговым статусом на момент его формирования. Платежи, которые завершатся позднее, обрабатывает потребитель Kafka. Если потребитель не работал дольше хранения событий, запустите его и повторите восстановление после завершения зависших платежей. На время восстановления PostgreSQL удерживает снимок транзакции, поэтому его длительность и нагрузку на базу следует учитывать для большого объёма.

На Kubernetes-стенде сначала дождитесь публикации и выкатки образа History.Service с поддержкой `--backfill`. Затем создайте разовый Job с образом текущего Deployment. В PowerShell:

```powershell
$image = kubectl -n highload get deployment history-service -o jsonpath='{.spec.template.spec.containers[0].image}'
$job = kubectl set image --local -f deploy/history-backfill.yaml "history-backfill=$image" -o yaml | kubectl create -f - -o jsonpath='{.metadata.name}'
kubectl -n highload get job $job
```

Переменная `$job` хранит имя созданного задания. Его состояние и журнал можно посмотреть командами:

```powershell
kubectl -n highload describe job $job
kubectl -n highload logs "job/$job"
```

Job читает PostgreSQL через `pg-rw` с учётными данными из существующего Secret `pg-app` и пишет в MongoDB. Политики `history-backfill-egress` и `history-backfill-to-postgres` вместе с политикой MongoDB разрешают необходимые подключения. Если Job завершился ошибкой, проверьте его журнал и создайте новый после устранения причины. Завершённое задание (успешное или нет) вместе с Pod и журналом удаляется автоматически через 7 суток (`ttlSecondsAfterFinished`), поэтому результат читайте до этого срока.

## Сверка истории (`--verify`)

`--verify` сравнивает каждый итоговый платёж PostgreSQL с его документом в MongoDB в обе стороны и по полям (`merchantId`, `amount`, `fee`, `currency`, `status`, `createdAt`, `finalizedAt` с точностью до миллисекунды). Читает из одного снимка PostgreSQL, как backfill, и ничего не пишет. Строка без документа получает `History__VerifySettleSeconds` (по умолчанию 30 с, от 0 до 3600; другое значение — ошибка при старте) на то, чтобы консьюмер её дописал, и считается потерянной, только если документа нет и после ожидания. Снимок закрывается до ожидания, чтобы PostgreSQL мог убирать старые версии строк; поэтому документы, дописанные за это время, могут не войти в число `documents walked in MongoDB`. Документ без строки в снимке проверяется ещё раз вне снимка: платёж, ставший итоговым уже после его начала, не ошибка, а платёж, которого в PostgreSQL нет или который не итоговый, — «сирота». Код выхода 1 при потерянных, изменённых или лишних документах:

```powershell
dotnet run --project src/History.Service -- --verify
```

В кластере — после выкатки образа с поддержкой `--verify` — разовый Job с тем же образом, что у Deployment; он носит метку backfill-задания, поэтому действуют те же сетевые политики:

```powershell
$image = kubectl -n highload get deployment history-service -o jsonpath='{.spec.template.spec.containers[0].image}'
$job = kubectl set image --local -f deploy/history-verify.yaml "history-verify=$image" -o yaml | kubectl create -f - -o jsonpath='{.metadata.name}'
kubectl -n highload wait --for=condition=complete "job/$job" --timeout=900s
kubectl -n highload logs "job/$job"
```

Срок хранения такой же, как у backfill: через 7 суток после завершения Job, Pod и журнал удаляются. Расхождение — не задержка: документ пишется один раз целиком из события и не обновляется. Потерянные документы возвращает `--backfill`; изменённые и сирот сначала разбирают по логу (откуда взялся документ), и только потом чинят.
