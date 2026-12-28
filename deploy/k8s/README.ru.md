# Стенд в Kubernetes (k3d)

[English](README.md) | **Русский**

Сервисы платформы, React-интерфейс, тестовый приёмник вебхуков, PostgreSQL, Kafka, Redis и дашборд телеметрии — в кластере k3d. PostgreSQL — три экземпляра под оператором CloudNativePG, с синхронной репликацией; как он переживает отказ ноды с основной базой — в [docs/postgres-failover.ru.md](../../docs/postgres-failover.ru.md).

| Манифест | Что | Порт в кластере |
|---|---|---|
| `kafka.yaml` | Kafka 4.3.2 под оператором Strimzi: три узла (брокер и контроллер KRaft в каждом), по одному на ноду; топик `payments.captured` — 3 реплики, `min.insync.replicas` 2 | `kafka-kafka-bootstrap:9092` |
| `redis.yaml` | Redis без персистентности | `redis:6379` |
| `mongodb.yaml` | MongoDB 8 для истории, один экземпляр и том local-path на 5 GiB | `mongodb:27017` |
| `dashboard.yaml` | Aspire dashboard: UI и приём OTLP | `dashboard:18888`, `dashboard:18889` |
| `bank-emulator.yaml` | эмулятор банка (Go), одна реплика: решения в памяти | `bank-emulator:5300` |
| `antifraud.yaml` | антифрод (Python) | `antifraud:8000` |
| `frontend.yaml` | React-приложение, две реплики NGINX без root | `frontend:8080` |
| `payments-api.yaml` | Payments.Api, от 2 до 4 реплик на разных нодах | `payments-api:8080` |
| `ledger-service.yaml` | Ledger.Service | `ledger-service:8080` |
| `history-service.yaml` | History.Service: события Kafka и список итоговых платежей из MongoDB | `history-service:8080` |
| `history-ingress.yaml` | список платежей из PostgreSQL и MongoDB через Traefik | `/merchants/...`, `/history/merchants/...` |
| `ingress.yaml` | `/` — React; `/payments`, `/balances`, `/invariants` — API через Traefik | `localhost:8080` снаружи |
| `traefik.yaml` | Traefik: таймаут подключения 1 с вместо 30 и повтор запроса на другом поде | — |
| `hpa.yaml` | HorizontalPodAutoscaler Payments.Api: 2–4 реплики по CPU | — |
| `otel-collector.yaml` | OpenTelemetry Collector: телеметрия сервисов — метрики в Prometheus, всё в Aspire dashboard | `otel-collector:4317` |
| `dashboards/` | дашборды Grafana «Платежи», «Устойчивость» и «Вебхуки»: JSON, из которого kustomize делает ConfigMap | — |
| `monitors.yaml` | что ещё собирает Prometheus: Traefik и Argo CD | — |
| `alerts.yaml` | правила алертов Prometheus | — |
| `postgres.yaml` | PostgreSQL: кластер CloudNativePG из трёх экземпляров и база `ledger`; пароль генерирует оператор (Secret `pg-app`) | `pg-rw:5432` — основной экземпляр |
| `network-policies.yaml` | кто к кому может подключаться внутри `highload`: всё закрыто, открыто только нужное ([docs/security.ru.md](../../docs/security.ru.md)) | — |
| `pdb.yaml` | PodDisruptionBudget для API, Ledger и фронтенда: при `kubectl drain` остаётся доступная реплика | — |

MongoDB использует постоянный том на диске одной ноды k3d. При потере этой ноды экземпляр не сможет автоматически перенести её локальные данные. Доступ к порту 27017 разрешён подам с меткой `app.kubernetes.io/name: history-service`. Аутентификация MongoDB для учебного стенда не включена. History.Service подключается к MongoDB и Kafka внутри кластера и отправляет телеметрию в OpenTelemetry Collector.

Список платежей из PostgreSQL доступен по `http://localhost:8080/merchants/42/payments`, а из MongoDB — по `http://localhost:8080/history/merchants/42/payments`. Traefik убирает префикс `/history` перед отправкой в History.Service. Параметры фильтрации и курсор передаются в обоих маршрутах одинаково. История MongoDB содержит итоговые платежи и может отставать от PostgreSQL.

## Запуск

1. **Кластер** (один раз):
   ```powershell
   k3d cluster create highload --agents 2 --api-port 127.0.0.1:6550 -p "127.0.0.1:8080:80@loadbalancer" `
     --k3s-arg "--kube-controller-manager-arg=node-monitor-grace-period=20s@server:0"
   kubectl -n kube-system scale deployment/coredns --replicas=2
   ```
   Три ноды, а не больше: на одном ноутбуке четвёртая нода — ещё один k3s на тех же ядрах, и переключение базы с ней было хуже, а не лучше ([опыт](../../docs/postgres-failover.ru.md#четвёртая-нода-опыт)). Отказоустойчивость дают вторые копии сервисов на разных нодах, а не число нод.

   Порт API задан явно и ниже 49152. Без `--api-port` k3d берёт случайный порт из динамического диапазона, а Windows (WinNAT, Hyper-V) после перезагрузки резервирует в этом диапазоне свои блоки: если порт кластера попал в такой блок, балансировщик k3d не стартует с ошибкой `bind: An attempt was made to access a socket in a way forbidden by its access permissions`, и `kubectl` не подключается. Занятые блоки: `netsh interface ipv4 show excludedportrange protocol=tcp`. Оба порта привязаны к `127.0.0.1`: без адреса Docker слушает на всех интерфейсах ноутбука, и стенд виден из локальной сети. Вторая реплика CoreDNS — см. [ниже](#coredns-в-двух-экземплярах).

   `node-monitor-grace-period=20s` вместо 50 с по умолчанию: остановленную ноду Kubernetes замечает за ~15 с, а не за ~50, и Traefik раньше перестаёт слать запросы в поды на ней ([опыт](../../docs/observability.ru.md#время-обнаружения-отказа-50-с--20-с)). Цена: нода, которая молчит дольше 20 с, считается мёртвой, и поды с неё выселяются — так бывает и при перезапуске контейнера server-0. На уже созданном кластере:
   ```powershell
   docker exec k3d-highload-server-0 sh -c "printf 'kube-controller-manager-arg:\n  - node-monitor-grace-period=20s\n' > /etc/rancher/k3s/config.yaml"
   docker restart k3d-highload-server-0
   ```
   Файл живёт в контейнере ноды: `k3d cluster delete` его стирает.

   После перезагрузки ноутбука или перезапуска Docker Desktop кластер сам не стартует: `k3d cluster start highload`. После старта — `.\deploy\backup-after-start.ps1`: копия PostgreSQL, если последней больше суток ([зачем](../../docs/postgres-failover.ru.md#копия-после-старта-стенда)).
2. **Образы сервисов** собирать не нужно. Их собирает CI и публикует в `ghcr.io/zr-roman/<сервис>:<коммит>`, а теги записывает в `kustomization.yaml` (блок `images:`). Кластер скачивает образы сам: они публичные. Образы Kafka (оператор Strimzi), Redis и дашборда ноды тоже скачивают сами.

   Без CI или без интернета — `deploy/release.ps1`: собирает образ на ноутбуке под тем же именем, загружает его в ноды (`k3d image import`, `imagePullPolicy: IfNotPresent` — кластер не пойдёт за ним в реестр) коммитит тег и отправляет коммит. Без интернета добавь `-NoPush` ([выкатка новой версии](#выкатка-новой-версии)).
3. **Пароли.** Пароль PostgreSQL в git не хранится вообще: его генерирует оператор CloudNativePG в кластере (Secret `pg-app`), сервисы читают его оттуда. Оператор — `deploy/argocd/cnpg.yaml`, ставит Argo CD; он нужен раньше стенда (шаг 5): без него типы `Cluster` и `Database` кластеру неизвестны. Пароль Grafana лежит в git зашифрованным: `deploy/monitoring/secrets/grafana-admin-sealed.yaml` — это SealedSecret. Открыть их может только контроллер Sealed Secrets в кластере (`deploy/argocd/sealed-secrets.yaml`, ставит Argo CD): у него закрытый ключ, а `kubeseal` на ноутбуке шифрует открытым. Контроллер нужен раньше стенда (шаг 5): без него тип `SealedSecret` кластеру неизвестен.

   **kubeseal** (один раз):
   ```powershell
   $v = "0.41.2"
   Invoke-WebRequest "https://github.com/bitnami/sealed-secrets/releases/download/v$v/kubeseal-$v-windows-amd64.tar.gz" -OutFile "$env:TEMP\kubeseal.tar.gz"
   New-Item -ItemType Directory -Force "$HOME\bin" | Out-Null
   tar -xzf "$env:TEMP\kubeseal.tar.gz" -C "$HOME\bin" kubeseal.exe
   [Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path", "User") + ";$HOME\bin", "User")
   ```

   **Зашифровать заново** — на новом кластере (у его контроллера новый ключ, старые файлы он не откроет) или при смене пароля:
   ```powershell
   kubectl -n monitoring create secret generic grafana-admin --from-literal=admin-user=admin --from-literal=admin-password='<пароль>' --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/monitoring/secrets/grafana-admin-sealed.yaml
   ```
   Затем коммит и push: Argo CD применит SealedSecret, контроллер обновит Secret. Grafana читает пароль при старте: после смены — `kubectl -n monitoring rollout restart deployment/monitoring-grafana`.

   Токен бота Telegram для Alertmanager — тоже SealedSecret. Токен выдаёт @BotFather (`/mybots` → бот → API Token); вводится скрыто:
   ```powershell
   $token = Read-Host "Токен бота" -MaskInput
   kubectl -n monitoring create secret generic alertmanager-telegram --from-literal=bot-token=$token --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/monitoring/secrets/alertmanager-telegram-sealed.yaml
   Remove-Variable token
   ```

   Ключи хранилища резервных копий PostgreSQL (`backup-store.yaml`) — тоже SealedSecret. Ключи случайные, помнить их не нужно: их читают только RustFS и плагин Barman Cloud из одного Secret.
   ```powershell
   $key = -join ((48..57) + (97..122) | Get-Random -Count 20 | % { [char]$_ })
   $secret = -join ((48..57) + (65..90) + (97..122) | Get-Random -Count 40 | % { [char]$_ })
   kubectl -n highload create secret generic backup-store --from-literal=ACCESS_KEY_ID=$key --from-literal=ACCESS_SECRET_KEY=$secret --dry-run=client -o yaml |
       kubeseal -o yaml > deploy/k8s/backup-store-sealed.yaml
   ```
   Kafka запускает оператор Strimzi (`deploy/argocd/strimzi.yaml`), его тоже ставит Argo CD, и он тоже нужен раньше стенда: без него типы `Kafka`, `KafkaNodePool` и `KafkaTopic` кластеру неизвестны.

   Резервные копии делает плагин Barman Cloud (`deploy/argocd/barman-cloud.yaml`), ему нужен cert-manager (`deploy/argocd/cert-manager.yaml`). Оба ставит Argo CD, и оба нужны раньше стенда: без плагина тип `ObjectStore` кластеру неизвестен. Порядок: `cert-manager.yaml`, дождаться Healthy, затем `barman-cloud.yaml`.

   **Ключ контроллера** — единственное, чего нет в git, и без него файлы в git не открыть. Сохранить вне репозитория (менеджер паролей):
   ```powershell
   kubectl -n kube-system get secret -l sealedsecrets.bitnami.com/sealed-secrets-key -o yaml > "$HOME\sealed-secrets-key.yaml"
   ```
   Восстановить на новом кластере: `kubectl apply -f "$HOME\sealed-secrets-key.yaml"`, затем `kubectl -n kube-system rollout restart deployment/sealed-secrets-controller` — контроллер читает ключи при старте; шифровать заново не нужно. Контроллер выпускает новый ключ раз в 30 дней (старые хранит и ими же открывает старые файлы): сохранять ключи стоит заново после каждого нового.

4. **Остановить стенд docker compose** — на два стенда сразу памяти не хватит:
   ```powershell
   docker compose down
   ```
5. **Развернуть через Argo CD.** Руками ставится только сам Argo CD, остальное он берёт из git. Порядок важен: ресурсы стенда — это `SealedSecret`, `Cluster` PostgreSQL, `Kafka`, `ObjectStore` копий, `ServiceMonitor` и `PrometheusRule`, и их типы появляются в кластере только вместе с операторами и мониторингом.
   ```powershell
   # Argo CD; dex (вход через SSO) стенду не нужен
   kubectl create namespace argocd
   kubectl apply -n argocd --server-side -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
   kubectl -n argocd scale deployment/argocd-dex-server --replicas=0
   kubectl -n argocd get pods -w                     # все 1/1

   # namespace стенда — раньше операторов
   kubectl apply -f deploy/k8s/namespace.yaml

   # операторы и настройки Traefik
   kubectl apply -f deploy/argocd/sealed-secrets.yaml -f deploy/argocd/cnpg.yaml -f deploy/argocd/strimzi.yaml -f deploy/argocd/cert-manager.yaml -f deploy/argocd/cluster.yaml
   kubectl -n argocd get applications -w             # все Synced и Healthy

   # плагин резервных копий (ему нужен готовый cert-manager) и мониторинг
   kubectl apply -f deploy/argocd/barman-cloud.yaml -f deploy/argocd/monitoring.yaml
   kubectl -n argocd get applications -w

   # стенд
   kubectl -n kube-system wait --for=condition=complete job/helm-install-traefik-crd job/helm-install-traefik --timeout=180s
   kubectl apply -f deploy/argocd/highload.yaml
   kubectl -n highload get pods -w
   ```
   Namespace `highload` создаётся раньше операторов, хотя он часть стенда: Strimzi следит только за ним (`watchNamespaces`) и кладёт туда свои RoleBinding. Без namespace синхронизация strimzi падает с `namespaces "highload" not found`; Argo CD повторяет её сам, с растущей паузой, и она проходит, когда namespace появится. Приложение стенда потом принимает namespace как свой: манифест тот же.

   Ключ Sealed Secrets (шаг 3) возвращается до приложения `sealed-secrets`: тогда контроллер находит его при первом старте, и перезапуск не нужен.

   Ожидание заданий Traefik нужно только на свежем кластере: k3s ставит Traefik и его типы ресурсов (`Middleware`, `ServersTransport` из `traefik.yaml`) через минуту после создания кластера, а без них синхронизация стенда падает с `no matches for kind "Middleware"`. Если команда отвечает `not found` — задания ещё не созданы, повторить через несколько секунд.
   Пока Kafka не готова, Ledger.Service падает на проверке топика и перезапускается (`CrashLoopBackOff`) — это нормально, через минуту-две все поды `Running` и `1/1`. Payments.Api стартует и без Kafka: топики он проверяет только перед первой отправкой из outbox. Оба сервиса падают, пока у PostgreSQL нет ни одной реплики: при синхронной репликации с `dataDurability: required` COMMIT ждёт реплику, первый экземпляр сервиса висит на коммите схемы с её advisory-блокировкой, а второй ждёт блокировку дольше `statement_timeout` и падает с `57014`. Когда `kubectl -n highload get cluster pg` покажет `Cluster in healthy state`, поды поднимутся сами; не ждать паузы перезапуска — `kubectl -n highload rollout restart deployment/payments-api`.

## Проверка

Всё доступно через Traefik на `http://localhost:8080` (`ingress.yaml`): Traefik распределяет запросы по всем готовым подам и не рвётся при их перезапуске, в отличие от `kubectl port-forward`.

| Адрес | Куда |
|---|---|
| `http://localhost:8080/` | React-интерфейс |
| `http://localhost:8080/payments` | Payments.Api |
| `http://localhost:8080/balances/...`, `/invariants` | Ledger.Service |
| `http://dashboard.localhost:8080` | дашборд телеметрии (в браузере) |

```powershell
$body = '{"merchantId": 42, "amount": 150000, "currency": "RUB"}'
$headers = @{ "Idempotency-Key" = [guid]::NewGuid().ToString() }
Invoke-RestMethod -Method Post -Uri http://localhost:8080/payments -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod http://localhost:8080/balances/merchants/42
Invoke-RestMethod http://localhost:8080/invariants
```

Нагрузка — тот же сценарий k6, адрес через `BASE_URL`:
```powershell
k6 run -e BASE_URL=http://localhost:8080 -e RATE=200 -e DURATION=60s load/payments.js
```

PostgreSQL: какой экземпляр основной, сколько соединений у сервисов, работает ли синхронная репликация:
```powershell
kubectl -n highload get cluster pg
$p = kubectl -n highload get cluster pg -o jsonpath='{.status.currentPrimary}'
kubectl -n highload exec $p -c postgres -- psql -U postgres -c "select datname, usename, count(*) from pg_stat_activity where datname in ('payments','ledger') group by 1,2"
kubectl -n highload exec $p -c postgres -- psql -U postgres -c "select application_name, state, sync_state from pg_stat_replication"
```

## Выкатка новой версии

Кластер синхронизирует из git Argo CD (`deploy/argocd/highload.yaml`), поэтому новая версия выкатывается через git, а не через `kubectl`. Backend CI проверяет и выпускает изменившиеся backend-сервисы. Frontend CI проверяет React и его Docker-образ, публикует `ghcr.io/zr-roman/frontend:<коммит>` и коммитит тег в Kustomize. Argo CD выкатывает новую версию после этого коммита. Подробно — в [docs/gitops.ru.md](../../docs/gitops.ru.md#выкатка-новой-версии).
```powershell
git push                                  # дальше CI; через несколько минут — коммит «Release: … (CI)»
git pull                                  # коммит бота, прежде чем коммитить своё
kubectl -n highload rollout status deployment/payments-api
```
Без CI или без интернета — скрипт: собирает образ здесь под тем же именем, загружает в ноды, коммитит тег и отправляет коммит:
```powershell
.\deploy\release.ps1 -Services payments-api
```
Без интернета добавь `-NoPush`: скрипт только закоммитит тег локально (базовые образы и зависимости должны быть уже в кэше). Argo CD выкатит его после `git push`.

Argo CD замечает новый тег в течение 3 минут, сразу — по кнопке Refresh. Откат — `git revert` коммита `Release: ...` и `git push`: тег возвращается к прошлому, прошлый образ лежит в ghcr.io.

## Удалить

```powershell
kubectl delete -k deploy/k8s     # всё, включая том Kafka
k3d cluster delete highload      # или весь кластер
```

## CoreDNS в двух экземплярах

k3s запускает CoreDNS в одном экземпляре. Если упадёт нода, на которой он живёт, в кластере пропадёт DNS, и ни один новый под не стартует: Payments.Api и Ledger.Service обращаются к `pg-rw`, `kafka-kafka-bootstrap` и `redis` по имени. Вторая реплика — на другой ноде:
```powershell
kubectl -n kube-system scale deployment/coredns --replicas=2
kubectl -n kube-system get pods -l k8s-app=kube-dns -o wide     # реплики должны быть на разных нодах
```
CoreDNS — системный компонент k3s, не часть `deploy/k8s`; после перезапуска сервера k3s может вернуть одну реплику — тогда команду повторить.

## Мониторинг

Prometheus и Grafana (чарт kube-prometheus-stack) ставит Argo CD: `deploy/argocd/monitoring.yaml`, настройки — `deploy/monitoring/values.yaml`. Пароль администратора Grafana — SealedSecret `deploy/monitoring/secrets/grafana-admin-sealed.yaml`, третий источник приложения `monitoring` (как его зашифровать — шаг 3 выше):
```powershell
kubectl apply -f deploy/argocd/monitoring.yaml
```
Три дашборда стенда — «Highload · Платежи», «Highload · Устойчивость» и «Highload · Вебхуки» — лежат в `deploy/k8s/dashboards/` и попадают в Grafana сами. В интерфейсе Grafana их можно менять, но не сохранять: изменённый дашборд — Export → JSON → файл в `dashboards/` → коммит.

Grafana наружу не опубликована:
```powershell
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80     # http://localhost:3000, admin и пароль из Secret
```

Алерты — `deploy/k8s/alerts.yaml` (PrometheusRule): недоступный под Payments.Api, 5xx клиентам, застрявший outbox, резервные копии PostgreSQL, зависшие платежи и fail open антифрода, нода NotReady, CrashLoopBackOff. Alertmanager отправляет сработавшие алерты в Telegram (`deploy/monitoring/values.yaml`); они же видны в его интерфейсе и в Grafana (Alerting → Alert rules, источник Alertmanager).
```powershell
kubectl -n monitoring port-forward svc/monitoring-alertmanager 9093:9093    # http://localhost:9093
kubectl -n monitoring port-forward svc/monitoring-prometheus 9090:9090      # http://localhost:9090/alerts — правила и их состояние
```

Что на дашбордах, почему мониторинг закреплён за server-0 и что показали опыты с отказом нод — в [docs/observability.ru.md](../../docs/observability.ru.md).

