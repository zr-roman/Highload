# Webhook Service

Сервис уведомлений из [этапа 6](../../docs/stage-6.md). При старте подключается к PostgreSQL, применяет первую версию схемы и только после этого запускает HTTP-сервер с `GET /healthz`. Приём событий Kafka, API подписок и отправка вебхуков ещё не реализованы. `/healthz` не проверяет доступность PostgreSQL после старта.

Для проверки будущей доставки добавлен отдельный [тестовый получатель webhook-sink](cmd/webhook-sink/README.md).

Переменная `WEBHOOK_ADDR` задаёт адрес прослушивания в формате `host:port`, по умолчанию `:5500`. Пустое значение, недопустимый адрес или порт вне диапазона 1–65535 завершают запуск с ошибкой. `WEBHOOK_DATABASE_URL` обязателен; пароль можно передать через стандартную переменную PostgreSQL `PGPASSWORD`. Не записывайте настоящие пароли в репозиторий. При недоступной базе или ошибке миграции процесс завершается; Kubernetes повторяет запуск. При SIGTERM или Ctrl+C сервис перестаёт принимать запросы и даёт выполняющимся запросам до 10 секунд на завершение.

Схема хранится в `internal/database/schema.sql`: `subscriptions`, `deliveries`, частичные индексы ожидающих доставок и истёкших аренд. `deliveries.body` хранит исходные байты запроса; пара `(payment_id, type)` уникальна. Транзакционная миграция отмечается в `webhook_schema_migrations` и защищена advisory lock при одновременном старте реплик. Секрет подписки будет храниться в базе открытым текстом для учебного стенда; API подписок и безопасное хранение ключей для промышленного использования ещё не реализованы.

Для локального запуска заранее создайте базу `webhooks` в PostgreSQL на `localhost:5433` и установите `PGPASSWORD`, если выбранному пользователю требуется пароль. Скрипт `db/create-databases.sql` предназначен для первоначального создания баз, а не для повторного запуска поверх существующих.

Запуск из корня репозитория в PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:WEBHOOK_DATABASE_URL = "postgres://postgres@localhost:5433/webhooks?sslmode=disable&connect_timeout=3"
go run .
```

В другом окне PowerShell:

```powershell
Invoke-WebRequest http://localhost:5500/healthz
```

Сборка и локальный запуск образа из корня репозитория:

```powershell
cd E:\Projects\Highload
docker build -f src/webhook-service/Dockerfile -t webhook-service:dev .
docker run --rm -p 5500:5500 -e WEBHOOK_DATABASE_URL="postgres://postgres@host.docker.internal:5433/webhooks?sslmode=disable&connect_timeout=3" -e PGPASSWORD webhook-service:dev
```

В другом окне PowerShell:

```powershell
Invoke-WebRequest http://localhost:5500/healthz
```

Контейнер запускается без root. Backend CI собирает образ `ghcr.io/zr-roman/webhook-service`, проверяет его Trivy, публикует, подписывает и прикладывает SBOM после успешных backend-проверок. Тег обновляется в `deploy/k8s/kustomization.yaml` отдельным коммитом CI.

Для Kubernetes добавлены Deployment и внутренний Service. После публикации образа, отправки манифестов в Git и синхронизации Argo CD проверка в PowerShell:

```powershell
kubectl -n argocd get application highload
kubectl -n highload rollout status deployment/webhook-service --timeout=180s
kubectl -n highload get pods -l app.kubernetes.io/name=webhook-service
kubectl -n highload port-forward service/webhook-service 15500:5500
```

Оставьте port-forward работающим и выполните в другом окне:

```powershell
Invoke-WebRequest http://localhost:15500/healthz
```

Ожидается `200 OK` и тело `ok`. Для PostgreSQL разрешено исходящее подключение сервиса к подам кластера `pg` на порту 5432; входящие подключения к вебхук-сервису по-прежнему закрыты, для проверки используется `kubectl port-forward`. Доступ к Kafka, получателям и маршрут API через Traefik будут добавлены вместе с соответствующей функциональностью.

Тесты:

```powershell
cd E:\Projects\Highload\src\webhook-service
go test ./...
go vet ./...
```

Backend CI дополнительно запускает `go test -race ./...` на Linux и учитывает результат в итоговой проверке `Backend checks`.
Для интеграционного теста PostgreSQL нужно отдельно указать `WEBHOOK_TEST_DATABASE_URL` на выделенную тестовую базу. Тест создаёт и удаляет только свою уникальную схему; без переменной он пропускается. В Backend CI используется временный контейнер PostgreSQL.
