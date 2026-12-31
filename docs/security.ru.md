# Безопасность стенда в k3d

[English](security.md) | **Русский**

Что сделано, чтобы взлом одного сервиса не давал доступа ко всему стенду, а уязвимый образ или подменённая зависимость не доходили до кластера. Стенд учебный и живёт на ноутбуке, но каждая мера — та же, что в продакшене, и проверена в кластере. Секреты — в [gitops.ru.md](gitops.ru.md) (Sealed Secrets), выкатка — там же (CI).

## Что сделано

| Слой | Мера | Где |
|---|---|---|
| Сеть | Внутри `highload` всё закрыто в обе стороны, открыто только нужное (NetworkPolicy): кто может прийти к поду и куда может пойти сам под | [network-policies.yaml](../deploy/k8s/network-policies.yaml), [network-policies-egress.yaml](../deploy/k8s/network-policies-egress.yaml) |
| Под | Не root, без capabilities, без повышения привилегий, seccomp, корневая ФС только для чтения | `securityContext` в манифестах `deploy/k8s/*.yaml` |
| Namespace | API-сервер отказывает поду, нарушающему профиль `restricted` (Pod Security Admission) | [deploy/k8s/namespace.yaml](../deploy/k8s/namespace.yaml) |
| Образ | Trivy проверяет образ до push в ghcr.io: критическая уязвимость с исправлением останавливает релиз | [Backend CI](../.github/workflows/backend-ci.yml), [Frontend CI](../.github/workflows/frontend-ci.yml) |
| Манифесты | kubeconform проверяет каждый манифест по схемам API Kubernetes и CRD до того, как его увидит Argo CD | [.github/workflows/manifests.yml](../.github/workflows/manifests.yml) |
| Происхождение | CI подписывает каждый образ (cosign, без ключей) и прикладывает к нему подписанный SBOM | [Backend CI](../.github/workflows/backend-ci.yml), [Frontend CI](../.github/workflows/frontend-ci.yml) |
| Зависимости | Dependabot: actions, NuGet, uv, npm, модули Go, базовые образы — раз в неделю, не раньше 7 дней после выхода версии | [.github/dependabot.yml](../.github/dependabot.yml) |
| Пакеты NuGet | NuGet Audit при restore: уязвимость high или critical, в том числе в транзитивном пакете, останавливает CI | [Directory.Build.props](../Directory.Build.props) |
| Пакеты npm | `npm audit` в CI для фронтенда и его линтеров: high или critical останавливает сборку | [Frontend CI](../.github/workflows/frontend-ci.yml) |
| Секреты в git | Gitleaks перед коммитом и в CI | [.gitleaks.toml](../.gitleaks.toml), [pre-commit](../.githooks/pre-commit), [Secrets](../.github/workflows/secrets.yml) |
| Секреты | Пароль PostgreSQL генерирует оператор в кластере и в git его нет; пароль Grafana в git только зашифрованным (Sealed Secrets) | [gitops.ru.md](gitops.ru.md) |

## Сеть: NetworkPolicy

Без политик любой под в namespace подключается к любому: взломанный antifraud мог бы читать Kafka или вызывать банк от имени Payments.Api. Сначала закрыто всё (`default-deny-ingress`), потом открыто то, что нужно по архитектуре:

| Куда | Кому можно |
|---|---|
| frontend, payments-api, ledger-service, dashboard UI | Traefik из `kube-system` |
| redis (6379 и Sentinel 26379) | payments-api, antifraud, сами копии Redis |
| kafka (политику делает Strimzi, `networkPolicyPeers` в kafka.yaml) | payments-api, ledger-service, webhook-service, history-service (своя политика), сами брокеры, под замеров `kafka-probe` |
| bank-emulator, antifraud | payments-api |
| otel-collector | payments-api, ledger-service, antifraud, history-service |
| PostgreSQL 5432 | payments-api, ledger-service, webhook-service, задание `history-backfill` |
| mongodb | history-service, задание `history-backfill` |
| webhook-sink | webhook-service |
| метрики webhook-service 5701 | Prometheus из `monitoring` |
| dashboard (OTLP) | otel-collector |

k3s применяет NetworkPolicy сам: в него встроен контроллер kube-router. Пробы kubelet приходят с ноды и проходят без отдельного правила; `kubectl port-forward` и `exec` идут через kubelet, а не через сеть подов.

**Проверено:** временный под без метки не подключился к Redis (`nc` — таймаут), тот же под с меткой `app.kubernetes.io/name=antifraud` — подключился. Нагрузка 100 платежей в секунду — без ошибок.

**Исходящий трафик** закрыт так же (`default-deny-egress`): каждому поду открыт DNS, остальное — только по явному правилу. Поэтому почти любой взломанный под не выйдет в интернет, в другие namespace и к хранилищам, которые ему не нужны. Исключение — webhook-service: он доставляет события продавцам, поэтому ему открыты публичные адреса IPv4 на порту 443.

| Кто | Куда может |
|---|---|
| payments-api | PostgreSQL 5432, брокеры Kafka 9092, redis, bank-emulator, antifraud, otel-collector |
| ledger-service | PostgreSQL 5432, брокеры Kafka 9092, otel-collector |
| antifraud | redis, otel-collector |
| history-service | брокеры Kafka 9092, mongodb 27017, otel-collector |
| задание `history-backfill` | PostgreSQL 5432, mongodb 27017 |
| webhook-service | PostgreSQL 5432, брокеры Kafka 9092, webhook-sink 5600, публичные адреса IPv4 на 443 |
| frontend | только DNS; API-запросы браузера проходят через Traefik |
| redis | копии Redis друг к другу: репликация и Sentinel |
| otel-collector | dashboard (OTLP), Prometheus в `monitoring` |
| PostgreSQL (CNPG) | друг к другу 5432/8000, хранилище копий 9000, API Kubernetes |
| Kafka (Strimzi) | брокеры друг к другу 9090–9092, API Kubernetes (Topic Operator) |
| bank-emulator, dashboard, backup-store | никуда, кроме DNS |

**Упрощение:** для сервисов, которым нужен внешний кластер, исходящие правила адаптированы под сеть k3d. Для фронтенда наружу разрешён только DNS; браузер ходит к API через Traefik.

## Под: securityContext и Pod Security Admission

У всех восьми подов `highload`:

- `runAsNonRoot: true` — kubelet не запустит контейнер от root;
- `seccompProfile: RuntimeDefault` — стандартный фильтр системных вызовов среды выполнения;
- `allowPrivilegeEscalation: false` — процесс не получит больше прав, чем при старте (setuid-файлы не помогут);
- `capabilities: drop: [ALL]` — ни одной привилегии ядра; сервисам на портах выше 1024 они не нужны;
- `automountServiceAccountToken: false` — под не получает токен API Kubernetes: ни один из этих сервисов к нему не обращается. То же задано в ServiceAccount `default` этого namespace ([namespace.yaml](../deploy/k8s/namespace.yaml)), поэтому новый под не получит токен и без этой строки. Исключение — PostgreSQL и Kafka: экземпляры PostgreSQL и компоненты Kafka обращаются к API под своими ServiceAccount, которые создают операторы;
- `readOnlyRootFilesystem: true` — у всех, кроме Kafka: её образ при старте пишет конфиг брокера в `/opt/kafka/config`. Тем, кому нужно куда-то писать (.NET-сервисы, antifraud), дан `/tmp` в памяти, до 64 МиБ. У dashboard в `/tmp` лежит база телеметрии, поэтому там обычный `emptyDir` на диске, до 1 ГиБ.

Пользователь задан числом там, где образ называет его по имени или стартует от root: по имени Kubernetes не может проверить, что это не root, и отказывается запускать под.

| Сервис | Пользователь | Почему |
|---|---|---|
| payments-api, ledger-service | 1654 из образа | `aspnet:10.0-noble-chiseled` уже без root |
| frontend | 101 из образа | `nginx-unprivileged` (slim), слушает порт 8080 |
| bank-emulator | 65532 из образа | `distroless/static:nonroot` |
| antifraud | 10001 | `USER antifraud` в Dockerfile |
| redis | 999:1000 | образ стартует от root и сам переключается на `redis` — здесь сразу `redis` |
| kafka | 1000:1000 | `appuser` образа, владелец файлов на томе данных |
| dashboard | 1654 | `app` в .NET-образах |

На namespace стоит `pod-security.kubernetes.io/enforce: restricted`: даже если настройки уберут из манифеста, API-сервер такой под не создаст.

**Проверено:** прикладные поды запускаются без root; Redis работает как `uid=999(redis)`, запись в корень — `Read-only file system`; под busybox от root отклонён: `violates PodSecurity "restricted:latest"` со списком нарушений.

## Образы и зависимости

**Trivy в CI.** Образ собирается в локальный Docker раннера, сканируется и только потом уходит в ghcr.io. В лог — уязвимости HIGH и CRITICAL, у которых есть исправление; критическая с исправлением останавливает релиз. Уязвимость без исправления релиз не останавливает: сделать с ней пока нечего.

Первые результаты по уже опубликованным образам:

| Образ | База | Пакетов ОС | HIGH / CRITICAL |
|---|---|---|---|
| ledger-service | `aspnet:10.0-noble-chiseled` | 8 | 0 / 0 |
| antifraud | `python:3.12-slim` (Debian 13) | 87 | 2 / 0 — zlib, исправлено в Debian |

Разница — в базовом образе: в chiseled-образе нет ни shell, ни пакетного менеджера, только то, что нужно для запуска .NET, — 8 пакетов против 87, и уязвимостям меньше где появиться. Уязвимость zlib у antifraud уйдёт со следующей сборкой: релиз пересобирает образ на свежем `python:3.12-slim`.

**Проверка правил обработки отчётов.** При изменении [скрипта обработки отчётов](../.github/scripts/image_scan.py), [его тестов](../.github/scripts/test_image_scan.py), [workflow](../.github/workflows/image-scan.yml) или [образа Trivy](../ci/trivy/Dockerfile) CI запускает модульные тесты на изменениях из PR и при push в `main`. Тесты имитируют ответы Docker. При запуске по расписанию или вручную workflow сначала тестирует `main` и только после успешных тестов сканирует выпущенные образы. Обе задачи используют один и тот же коммит.

**Выпущенные образы раз в неделю.** Проверка в CI видит образ только при сборке, а сервис, который никто не меняет, не пересобирается месяцами. Поэтому по понедельникам workflow [Released images](../.github/workflows/image-scan.yml) проверяет образы, теги которых записаны в `deploy/k8s/kustomization.yaml` на `main`, то есть те, что работают в кластере. Порог тот же: критическая уязвимость с исправлением роняет прогон, и GitHub присылает письмо. Запустить проверку можно и вручную, на вкладке Actions. Исправление — обновить пакет или базовый образ, обычно через pull request от Dependabot: после этого CI пересоберёт сервис. Если базовый образ исправили под тем же тегом, сервис пересоберёт любой коммит, меняющий его исходники.

**Закреплённые версии.** Trivy запускается из образа `aquasec/trivy` фиксированной версии, а не через `trivy-action` и не `latest`: в марте 2026 теги `trivy-action` и образ `latest` подменили на версии, крадущие секреты CI. Поэтому образ закреплён по digest и в одном месте, [ci/trivy/Dockerfile](../ci/trivy/Dockerfile): все три workflow сканирования читают его оттуда. Новую версию Dependabot предлагает не раньше чем через 7 дней после выхода, а вливается она осознанно.

При изменении `ci/trivy/Dockerfile` или самого workflow проверка [Trivy image](../.github/workflows/trivy-check.yml) запускается в PR и при push в `main`. Её можно запустить и вручную на вкладке Actions. Workflow проверяет имя репозитория, формат тега версии и SHA-256 digest, скачивает образ по digest и запускает `trivy --version`. Команда должна завершиться успешно и вывести ровно одну версию, совпадающую с тегом. Происхождение образа эта проверка не подтверждает.

**Пакеты в образе фронтенда.** Базовый образ — вариант `slim`: 21 пакет вместо 71, без `curl` и динамических модулей NGINX, которые для раздачи статики не нужны. Dockerfile выполняет `apk upgrade`: так в образ попадают исправления Alpine, вышедшие после базового образа. При публикации этот этап всегда собирается без кэша: иначе при неизменном интерфейсе шаг взялся бы из прошлой сборки, без исправлений, вышедших после неё.

**Образ antifraud без pip.** Пакеты ставит uv на этапе сборки, сам сервис ничего не устанавливает. pip удалён из итогового образа, потому что носит внутри собственные копии библиотек: в них Trivy нашёл старый setuptools с уязвимостью high, и обновление зависимостей сервиса его не затрагивает.

**Actions по SHA.** Сторонние actions (`docker/*`, `golangci`, `sigstore`, `astral-sh`) закреплены полным SHA коммита, версия — в комментарии: тег можно перевесить на другой код, SHA — нет. Это важно, потому что те же workflow публикуют образы и держат ключ релизного GitHub App. Собственные `actions/*` GitHub остаются на мажорных тегах. Dependabot обновляет SHA вместе с комментарием.

**Dependabot.** Раз в неделю pull request'ы с новыми версиями: GitHub Actions, NuGet (`Directory.Packages.props`), uv (`uv.lock` antifraud), npm (фронтенд и его линтеры), модули Go (webhook-service), базовые образы Dockerfile и образы в манифестах. Каждый проходит тесты CI. Новую версию Dependabot предлагает не раньше чем через 7 дней после выхода (`cooldown`): подменённые пакеты обычно находят и отзывают раньше.

**NuGet Audit.** Для `net10.0` `dotnet restore` сверяет все пакеты, включая транзитивные, с базой уязвимостей nuget.org. В CI предупреждения считаются ошибками, поэтому без исключения уязвимость уровня low в тестовом пакете остановила бы любой релиз. Сборку останавливают только high (NU1903) и critical (NU1904), low и moderate остаются в логе. Trivy эту проверку не заменяет: он видит только то, что попало в образ, и только на `main`, а аудит видит и тестовые пакеты и работает в pull request.

**npm audit.** Frontend CI проверяет с тем же порогом `package-lock.json` фронтенда и его линтеров (`frontend/tools/lint`). Оба набора ставит `npm ci`, строго по lock-файлу: в CI те же версии, что на ноутбуке, и туда не попадёт пакет, выпущенный час назад.

## Секреты в git

Репозиторий публичный, поэтому отправленный в него секрет надо считать утёкшим и менять, даже если следующий коммит его удалил. Поэтому Gitleaks проверяет дважды:

- **перед коммитом**: хук [.githooks/pre-commit](../.githooks/pre-commit) проверяет подготовленные изменения. Хуки из репозитория git сам не включает, это делается один раз на клон (команды ниже). Если Gitleaks не установлен, хук останавливает коммит, а не пропускает проверку молча;
- **в CI**: workflow `Secrets` проверяет всю историю ветки на каждый push и pull request. Он ловит коммит, сделанный без хука, но к этому моменту секрет уже опубликован.

Известные ложные срабатывания записаны в [.gitleaks.toml](../.gitleaks.toml): значения, зашифрованные `kubeseal`, и тестовый секрет подписи вебхуков. Исключения сверяют само значение, а не только файл, поэтому открытый токен в `*-sealed.yaml` всё равно найдётся.

Если настоящий секрет нашёлся уже после push: сначала отозвать и заменить его, потом добавить fingerprint из отчёта Gitleaks в `.gitleaksignore`, иначе CI останется красным из-за истории.

## Цепочка поставок: манифесты, подпись, SBOM

Trivy отвечает на вопрос «нет ли в образе известных уязвимостей». Ещё три вопроса — что в кластер попадёт корректный манифест, что запущенный образ собран нашим CI, и что именно в нём лежит.

**kubeconform.** Отдельный workflow `manifests.yml` на каждый push и pull request, меняющий `deploy/**` (`backend-ci.yml` такие коммиты пропускает). Он рендерит `deploy/k8s` так же, как Argo CD, через `kustomize build`, и проверяет 38 ресурсов по схемам Kubernetes 1.35, а также Applications Argo CD и SealedSecrets. Схемы CRD (CNPG, Prometheus Operator, Traefik, Argo CD, Sealed Secrets) берутся из каталога datreeio/CRDs-catalog. Режим `-strict`: неизвестное поле — ошибка, поэтому ловится и опечатка в необязательном поле, которое иначе API-сервер молча отбросил бы. Тип без схемы тоже ошибка, а не пропуск: новый CRD нужно добавить осознанно. Без этой проверки опечатка видна только как упавшая синхронизация в Argo CD, уже после push. Проверено: `contianers:` вместо `containers:` — `Invalid: 1`. Бинарники kustomize и kubeconform скачиваются фиксированных версий и сверяются с SHA-256 из их релизов.

**Подпись образа (cosign, keyless).** После push CI подписывает образ по digest, а не по тегу: тег можно перевесить на другой образ, digest — нет. Ключа нет вообще, хранить и утечь нечему. cosign обменивает OIDC-токен прогона GitHub Actions (`id-token: write`) на сертификат Fulcio сроком в минуты. В сертификате записано, кто подписал: репозиторий, workflow и ветка. Подпись ложится в GHCR рядом с образом, запись о ней — в публичный журнал прозрачности Rekor. Проверка подписи отвечает на вопрос «собран ли этот образ workflow `backend-ci.yml` из `main` репозитория zr-roman/Highload» — а не «у кого был ключ».

**SBOM.** Trivy составляет список пакетов образа в формате CycloneDX: пакеты ОС, NuGet, pip, Go-модули с версиями. cosign прикладывает его к образу как подписанную аттестацию. Когда выходит новая CVE в какой-то библиотеке, ответ на вопрос «в каких образах она есть» берётся из реестра, без скачивания и сканирования всех образов заново.

Подписаны только образы, собранные после этого изменения: CI собирает образ, только когда изменились его исходники. Для проверки фронтенда используется identity workflow `frontend-ci.yml`, для сервисов — `backend-ci.yml`.

## Что упрощено по сравнению с продакшеном

| На стенде | В продакшене |
|---|---|
| Исходящий трафик к API-серверу открыт на любой адрес с портом 6443: адрес сервера — адрес ноды в сети k3d | Конкретный адрес или подсеть control plane |
| Подпись и SBOM создаются, но кластер их не проверяет | Admission-политика (Kyverno, policy-controller Sigstore): под с неподписанным образом или образом не из нашего CI не запускается |
| SBOM лежат в реестре, но никто их не читает | SBOM собираются в одно место (Dependency-Track), новая CVE сразу показывает затронутые сервисы |
| Pod Security Admission | Плюс политики (Kyverno, Gatekeeper): только образы из своего реестра, обязательные лимиты, запрет `latest` |
| Трафик между подами без шифрования | mTLS через service mesh |
| Базовые образы по тегу | По digest, обновляет Dependabot |
| Нет наблюдения за поведением процессов | Runtime-защита (Falco): оболочка в контейнере, неожиданный сетевой вызов |

## Как проверить

```powershell
# Секреты: установить Gitleaks и включить хук (один раз на клон), затем проверить всю историю
winget install Gitleaks.Gitleaks
git config core.hooksPath .githooks
gitleaks git --redact --verbose

# NuGet: уязвимые пакеты, включая транзитивные
dotnet list payments-platform.slnx package --vulnerable --include-transitive

# Политики и поды
kubectl -n highload get networkpolicy
kubectl -n highload get pods

# Токена API нет: команда не должна ничего вывести. Она смотрит на работающие поды, кроме PostgreSQL и Kafka, которым API нужен; любое имя — под с лишним токеном
kubectl -n highload get pods -l '!cnpg.io/cluster,!strimzi.io/cluster' --field-selector status.phase=Running -o json | ConvertFrom-Json | ForEach-Object items | Where-Object { $_.spec.volumes.projected.sources.serviceAccountToken } | ForEach-Object { $_.metadata.name }

# Сеть: без метки к Redis не пустит, с меткой antifraud — пустит. Под сам соответствует restricted, иначе его не пустит admission.
$sc = '{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":65534,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"np-test","image":"busybox:1.37","command":["nc","-zv","-w","3","redis-0.redis","6379"],"securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}'
kubectl -n highload run np-test --rm -it --restart=Never --image=busybox:1.37 --overrides=$sc
kubectl -n highload run np-test --rm -it --restart=Never --image=busybox:1.37 --labels=app.kubernetes.io/name=antifraud --overrides=$sc

# Под: не root, корень только для чтения, admission отклоняет root
kubectl -n highload exec redis-0 -c redis -- id
kubectl -n highload exec redis-0 -c redis -- touch /x
kubectl -n highload run psa-test --rm -it --restart=Never --image=busybox:1.37 -- id

# Манифесты: та же проверка, что в CI (kustomize и kubeconform в PATH)
kustomize build deploy/k8s | kubeconform -strict -summary -kubernetes-version 1.35.0 -schema-location default -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' -

# Подпись и SBOM: старые образы подписаны прежним путём workflow, новые — новым
$oldId = '--certificate-identity=https://github.com/zr-roman/Highload/.github/workflows/ci.yml@refs/heads/main'
$newId = '--certificate-identity=https://github.com/zr-roman/Highload/.github/workflows/backend-ci.yml@refs/heads/main'
$frontendId = '--certificate-identity=https://github.com/zr-roman/Highload/.github/workflows/frontend-ci.yml@refs/heads/main'
$iss = '--certificate-oidc-issuer=https://token.actions.githubusercontent.com'
cosign verify $oldId $iss ghcr.io/zr-roman/ledger-service:<старый-тег>
cosign verify-attestation --type cyclonedx $oldId $iss ghcr.io/zr-roman/ledger-service:<старый-тег> > $null
cosign verify $newId $iss ghcr.io/zr-roman/ledger-service:<новый-тег>
cosign verify-attestation --type cyclonedx $newId $iss ghcr.io/zr-roman/ledger-service:<новый-тег> > $null
cosign verify $frontendId $iss ghcr.io/zr-roman/frontend:<тег>
cosign verify-attestation --type cyclonedx $frontendId $iss ghcr.io/zr-roman/frontend:<тег> > $null

# Образ: то же сканирование, что в CI
$trivy = (Select-String '^FROM (\S+)' ci/trivy/Dockerfile).Matches[0].Groups[1].Value
docker run --rm $trivy image --severity HIGH,CRITICAL --ignore-unfixed --no-progress ghcr.io/zr-roman/ledger-service:<тег>
```
