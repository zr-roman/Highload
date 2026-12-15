# Webhook Service

Сервис уведомлений из [этапа 6](../../docs/stage-6.md). При старте применяет миграции PostgreSQL и читает итоговые события из Kafka. Доставщик отправляет подписанные вебхуки на публичные адреса и явно разрешённые тестовые исключения. `/healthz` не проверяет доступность PostgreSQL или Kafka после старта.

Для проверки будущей доставки добавлен отдельный [тестовый получатель webhook-sink](cmd/webhook-sink/README.md).

Переменная `WEBHOOK_ADDR` задаёт адрес прослушивания в формате `host:port`, по умолчанию `:5700`. Пустое значение, недопустимый адрес или порт вне диапазона 1–65535 завершают запуск с ошибкой. `WEBHOOK_DATABASE_URL` обязателен; пароль можно передать через стандартную переменную PostgreSQL `PGPASSWORD`. Не записывайте настоящие пароли в репозиторий. При недоступной базе или ошибке миграции процесс завершается; Kubernetes повторяет запуск. При SIGTERM или Ctrl+C сервис перестаёт принимать запросы и даёт выполняющимся запросам до 10 секунд на завершение.

Метрики Prometheus доступны на отдельном `WEBHOOK_METRICS_ADDR` (по умолчанию `:5701`) по пути `/metrics`. В k3d их собирает PodMonitor; административный API через порт метрик недоступен. Значения очереди получаются из PostgreSQL при сборе, поэтому проверять также `webhook_queue_scrape_success`. Описание метрик, алертов и ограничений — в [наблюдаемости](../../docs/observability.md#вебхуки).

`WEBHOOK_KAFKA_BROKERS` — адреса брокеров через запятую, по умолчанию `localhost:9092`; в k3d используется `kafka-kafka-bootstrap:9092`. Группа `webhooks` читает обе темы итоговых событий с самого раннего доступного смещения при первом запуске. Доставки создаются только для включённых подписок, существовавших на момент итогового события. Смещение подтверждается после записи, а повтор не создаёт вторую доставку. Некорректное событие пропускается с предупреждением и метрикой `webhook_inbox_invalid_events_total`; тело события не записывается в журнал и отдельная таблица брака не ведётся. Если подтверждение смещения не удалось, событие будет прочитано снова, поэтому метрика считает попытки, а не уникальные сообщения. Ошибка PostgreSQL или подтверждения Kafka останавливает обработку без успешного подтверждения, и сообщение повторяется после перезапуска. Kafka на стенде хранит события ограниченное время, поэтому длительный простой может привести к потере непрочитанных событий.

`WEBHOOK_DELIVERY_URLS` — точные доверенные исключения для частных адресов через запятую; в k3d указан учебный `http://webhook-sink:5600/webhook`. Остальные URL проходят проверку публичности всех адресов DNS и повторную проверку при соединении, которое выполняется непосредственно к проверенному IP; редиректы запрещены. Исключения задаёт только администратор. Сетевая политика стенда разрешает публичные IPv4-адреса; исходящий IPv6 на стенде отдельно не настроен. Успешным считается ответ 2xx; ошибки повторяются по расписанию и после восьмой неудачи попадают в `dead`. Ответ 410 сразу переводит доставку в `dead` и отключает соответствующую подписку; другие ожидающие доставки отключённой подписки автоматически в DLQ не переводятся. Доставка выполняется минимум один раз, поэтому получатель должен отбрасывать повтор по `Webhook-Id`.

Внутренний API подписки: `PUT /merchants/{id}/webhook` с телом `{"url":"..."}`, `GET` и `DELETE` по тому же пути. Создание возвращает секрет один раз; обновление URL и повторное включение сохраняют существующий секрет и его не показывают. `DELETE` выключает подписку, но не удаляет секрет и накопленные доставки. API не имеет аутентификации и предназначен только для закрытого учебного стенда. Секрет хранится открытым текстом в PostgreSQL; для промышленного развёртывания необходимо шифрование с использованием KMS.

Параметры: `WEBHOOK_RETRY_INTERVALS` (список длительностей, по умолчанию `1s,5s,30s,2m,10m,1h,6h`), `WEBHOOK_RETRY_JITTER` (доля, по умолчанию `0.2`), `WEBHOOK_RETRY_AFTER_MAX` (по умолчанию `1h`), `WEBHOOK_BREAKER_THRESHOLD` (по умолчанию `3`) и `WEBHOOK_BREAKER_PAUSE` (по умолчанию `1m`). Breaker общий для URL и хранится в PostgreSQL. Для просмотра DLQ используйте `GET /merchants/{id}/webhook-deliveries?status=dead` (до 100 записей), для возврата — `POST /merchants/{id}/webhook-deliveries/{deliveryId}/replay`. API доступен только внутри учебного стенда и не имеет аутентификации. Повторная постановка сохраняет ID события, но не включает выключенную подписку и не сбрасывает открытый breaker.

Схема хранится в `internal/database/schema.sql`: `subscriptions`, `deliveries`, частичные индексы ожидающих доставок и истёкших аренд. `deliveries.body` хранит исходные байты запроса; пара `(payment_id, type)` уникальна. Миграции выполняются по порядку в транзакции, записываются в `webhook_schema_migrations` и защищены advisory lock при одновременном старте реплик. Следующую миграцию следует добавить в список `migrations` с новой версией, не меняя уже применённые. Если история базы содержит неизвестную версию или пропуск, сервис прекращает запуск: старую версию приложения нельзя автоматически откатить после применения новой миграции. Секрет подписки будет храниться в базе открытым текстом для учебного стенда; API подписок и безопасное хранение ключей для промышленного использования ещё не реализованы.

Для локального запуска заранее создайте базу `webhooks` в PostgreSQL на `localhost:5433` и установите `PGPASSWORD`, если выбранному пользователю требуется пароль. Скрипт `db/create-databases.sql` предназначен для первоначального создания баз, а не для повторного запуска поверх существующих.

Запуск из корня репозитория в PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:WEBHOOK_DATABASE_URL = "postgres://postgres@localhost:5433/webhooks?sslmode=disable&connect_timeout=3"
go run .
```

В другом окне PowerShell:

```powershell
Invoke-WebRequest http://localhost:5700/healthz
```

Сборка и локальный запуск образа из корня репозитория:

```powershell
cd E:\Projects\Highload
docker build -f src/webhook-service/Dockerfile -t webhook-service:dev .
docker run --rm -p 5700:5700 -e WEBHOOK_DATABASE_URL="postgres://postgres@host.docker.internal:5433/webhooks?sslmode=disable&connect_timeout=3" -e PGPASSWORD webhook-service:dev
```

В другом окне PowerShell:

```powershell
Invoke-WebRequest http://localhost:5700/healthz
```

Контейнер запускается без root. Backend CI собирает образ `ghcr.io/zr-roman/webhook-service`, проверяет его Trivy, публикует, подписывает и прикладывает SBOM после успешных backend-проверок. Тег обновляется в `deploy/k8s/kustomization.yaml` отдельным коммитом CI.

Для Kubernetes добавлены Deployment и внутренний Service. После публикации образа, отправки манифестов в Git и синхронизации Argo CD проверка в PowerShell:

```powershell
kubectl -n argocd get application highload
kubectl -n highload rollout status deployment/webhook-service --timeout=180s
kubectl -n highload get pods -l app.kubernetes.io/name=webhook-service
kubectl -n highload port-forward service/webhook-service 15700:5700
```

Оставьте port-forward работающим и выполните в другом окне:

```powershell
Invoke-WebRequest http://localhost:15700/healthz
```

Ожидается `200 OK` и тело `ok`. Разрешены исходящие подключения к PostgreSQL, брокерам Kafka, тестовому webhook-sink и публичным IPv4-получателям; входящие подключения к вебхук-сервису закрыты, для проверки используется `kubectl port-forward`. Маршрут API через Traefik ещё не добавлен.

Полный запуск тестов требует отдельной тестовой базы PostgreSQL и изолированного брокера Kafka. Интеграционный тест Kafka включается переменной `WEBHOOK_TEST_KAFKA_BROKER`; без неё он пропускается, о чём сообщает `go test -v`. В Backend CI он запускается с отдельными контейнерами PostgreSQL и Kafka. Не используйте для этого теста брокер действующего стенда: тест создаёт сообщения и потребительские группы. Для PostgreSQL, например, в PowerShell:

```powershell
docker run -d --rm --name webhook-postgres-test -e POSTGRES_USER=webhook_test -e POSTGRES_PASSWORD=webhook_test -e POSTGRES_DB=webhooks_test -p 127.0.0.1:15443:5432 postgres:17-alpine
docker exec webhook-postgres-test pg_isready -h 127.0.0.1 -U webhook_test -d webhooks_test
```

Когда `pg_isready` сообщит `accepting connections`, запустите тесты:

```powershell
$env:WEBHOOK_TEST_DATABASE_URL = "postgres://webhook_test:webhook_test@127.0.0.1:15443/webhooks_test?sslmode=disable"
cd E:\Projects\Highload\src\webhook-service
go test ./...
go vet ./...
docker stop webhook-postgres-test
Remove-Item Env:WEBHOOK_TEST_DATABASE_URL
```

Backend CI дополнительно запускает `go test -race ./...` на Linux и учитывает результат в итоговой проверке `Backend checks`.
Интеграционный тест создаёт и удаляет только свою уникальную схему в указанной базе; при отсутствии `WEBHOOK_TEST_DATABASE_URL` он завершается ошибкой, а не пропускается. В Backend CI используется отдельный временный контейнер PostgreSQL.
