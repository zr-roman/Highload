# Тестовый получатель вебхуков

[English](README.md) | **Русский**

`webhook-sink` — учебный HTTP-получатель для испытания будущего доставщика. Он проверяет подпись по исходным байтам и временное окно по [контракту](../../../../docs/webhooks-contract.ru.md). Состояние хранится в памяти одного процесса и теряется при перезапуске; это не промышленный сервис. Доступ к `GET /received` не защищён, поэтому использовать получатель следует только на закрытом тестовом стенде.

## Настройки

| Переменная | Назначение |
|---|---|
| `SINK_SECRET` | Обязательный тестовый секрет подписи. Он не возвращается в ответах и не записывается в журнал. |
| `SINK_ADDR` | Адрес HTTP-сервера, по умолчанию `:5600`. |
| `SINK_MODE` | `normal` (по умолчанию), `delay`, `status`, `hang`, `disconnect` или `every`. |
| `SINK_DELAY` | Задержка в режиме `delay`, например `500ms` или `2s`; по умолчанию `100ms`, максимум 1 час. |
| `SINK_STATUS` | Код ответа в режиме `status`, от 400 до 599; по умолчанию 503. |
| `SINK_RETRY_AFTER` | Необязательное значение заголовка `Retry-After` для ответов 429 и 503. |
| `SINK_FAIL_EVERY` | В режиме `every` каждый k-й проверенный запрос получает 503; по умолчанию k = 2. |

`normal` возвращает 204; `delay` откладывает успешный ответ; `status` возвращает заданную ошибку; `hang` ждёт отмены запроса; `disconnect` закрывает соединение без ответа. В неуспешных режимах событие не сохраняется как принятое. При `every` счётчик общий для всех корректно подписанных запросов, а не отдельный для продавца.

`POST /webhook` принимает JSON размером до 1 МиБ и требует три заголовка подписи. `eventId` в теле должен совпадать с `Webhook-Id`. Неверная подпись или метка времени вне допустимого окна — слишком старая или слишком далеко в будущем — дают 401, неверное тело — 400. `GET /received` возвращает число корректных подписанных попыток и принятые события с числом доставок и дублей; неверные подписи в счётчик попыток не входят. Порядок событий в ответе не гарантируется. `GET /healthz` проверяет работу HTTP-сервера.

Для smoke на закрытом учебном стенде настройка `SINK_ALLOW_TEST_SECRETS=true` включает тестовые `PUT` и `DELETE /__test__/secrets/{merchantId}`. PUT принимает JSON с полем `secret`: sink проверяет события этого продавца отдельным секретом, не меняя общий `SINK_SECRET`; DELETE удаляет запись из памяти. Секреты не возвращаются в ответах. Эти методы не имеют аутентификации, поэтому режим выключен по умолчанию и разрешён только для тестового sink внутри доверенного стенда; открывать его наружу нельзя.

## Локальный запуск

Из корня репозитория в PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:SINK_SECRET = "whsec_local_test"
go run ./cmd/webhook-sink
```

Оставьте это окно открытым. В другом окне создайте и отправьте подписанное событие:

```powershell
$secret = "whsec_local_test"
$id = "evt_demo"
$timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds().ToString()
$body = '{"eventId":"evt_demo","type":"payment.captured"}'
$signed = $id + "." + $timestamp + "." + $body
$hmac = [System.Security.Cryptography.HMACSHA256]::new([Text.Encoding]::UTF8.GetBytes($secret))
$signature = "v1," + [Convert]::ToBase64String($hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes($signed)))
$headers = @{ "Webhook-Id" = $id; "Webhook-Timestamp" = $timestamp; "Webhook-Signature" = $signature }
Invoke-WebRequest http://localhost:5600/webhook -Method Post -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:5600/received
```

Ожидается ответ 204 и одно событие. Повторите `Invoke-WebRequest` в пределах пяти минут и снова запросите `/received`: `duplicates` увеличится. Через пять минут нужно заново сформировать метку времени и подпись. Остановите получатель через `Ctrl+C`.

Для другого режима задайте переменные перед запуском. Например:

```powershell
$env:SINK_MODE = "status"
$env:SINK_STATUS = "429"
$env:SINK_RETRY_AFTER = "5"
```

## Docker

```powershell
cd E:\Projects\Highload
docker build -f src/webhook-service/cmd/webhook-sink/Dockerfile -t webhook-sink:dev .
docker run --rm -p 5600:5600 -e SINK_SECRET=whsec_local_test webhook-sink:dev
```

Образ запускается без root. Backend CI собирает и публикует `ghcr.io/zr-roman/webhook-sink` после успешных проверок, а затем обновляет тег в Kustomize. Публикация также включает проверку Trivy, подпись и SBOM.

## Проверка в k3d

После отправки изменений и завершения Backend CI дождитесь коммита CI с тегом образа и синхронизации Argo CD. Пока опубликованного тега нет, pod может находиться в `ImagePullBackOff`.

```powershell
kubectl -n argocd get application highload
kubectl -n highload rollout status deployment/webhook-sink --timeout=180s
kubectl -n highload get pods -l app.kubernetes.io/name=webhook-sink
kubectl -n highload get service webhook-sink
kubectl -n highload get deployment webhook-sink -o jsonpath='{.spec.template.spec.containers[0].image}'
kubectl -n highload port-forward service/webhook-sink 15600:5600
```

В другом окне:

```powershell
Invoke-WebRequest http://localhost:15600/healthz
Invoke-RestMethod http://localhost:15600/received
```

Для проверки подписи используйте команды из раздела «Локальный запуск», заменив порт `5600` на `15600`. Настройка в манифесте использует публичное тестовое значение `whsec_local_test`; это не секрет продавца, и для реальных уведомлений его использовать нельзя. Сетевые политики разрешают доступ к получателю только из `webhook-service`; тест через `kubectl port-forward` проходит отдельно. Получатель хранит события в памяти одной реплики и при перезапуске теряет их.
