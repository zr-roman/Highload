# Webhook Service

Каркас сервиса уведомлений из [этапа 6](../../docs/stage-6.md). Сейчас он только запускает HTTP-сервер и отвечает `ok` на `GET /healthz`. Приём событий Kafka, подписки и отправка вебхуков ещё не реализованы. Успешный `/healthz` подтверждает работу HTTP-сервера, а не готовность будущих зависимостей.

Для проверки будущей доставки добавлен отдельный [тестовый получатель webhook-sink](cmd/webhook-sink/README.md).

Переменная `WEBHOOK_ADDR` задаёт адрес прослушивания в формате `host:port`, по умолчанию `:5500`. Пустое значение, недопустимый адрес или порт вне диапазона 1–65535 завершают запуск с ошибкой. При SIGTERM или Ctrl+C сервис перестаёт принимать запросы и даёт выполняющимся запросам до 10 секунд на завершение.

Запуск из корня репозитория в PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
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
docker run --rm -p 5500:5500 webhook-service:dev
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

Ожидается `200 OK` и тело `ok`. Правила сети стенда пока запрещают обычные входящие подключения к сервису и его выход к зависимостям; `kubectl port-forward` используется для проверки. Доступ к Kafka, PostgreSQL, получателям и маршрут API через Traefik будут добавлены вместе с соответствующей функциональностью.

Тесты:

```powershell
cd E:\Projects\Highload\src\webhook-service
go test ./...
go vet ./...
```

Backend CI дополнительно запускает `go test -race ./...` на Linux и учитывает результат в итоговой проверке `Backend checks`.
