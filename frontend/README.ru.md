# React-фронтенд платёжной платформы

[English](README.md) | **Русский**

Интерфейс на React и TypeScript для ручной проверки сценариев первой версии. Состав и поведение сценариев описаны в [`docs/frontend-scope.ru.md`](../docs/frontend-scope.ru.md).

## Требования

- Node.js 26 и npm из его поставки. Версия задана в `engines` файла `package.json`, CI берёт её оттуда; на другой мажорной версии `npm ci` останавливается с `EBADENGINE` (`engine-strict` в `.npmrc`). При переходе на следующую меняйте вместе `engines`, `@types/node` и образ в `Dockerfile`.

## Локальный запуск (PowerShell)

```powershell
Copy-Item .env.example .env.local
npm ci
npm run dev
```

Vite выведет адрес локального dev-сервера на порту 5173. По умолчанию Vite проксирует `/payments`, `/balances`, `/invariants` и `/history` через Traefik на `VITE_API_PROXY_TARGET` (`http://localhost:8080`), чтобы локальная разработка не зависела от CORS-настроек уже запущенных API. Если нужно обращаться к API из браузера напрямую, заполните `VITE_PAYMENTS_API_URL`, `VITE_LEDGER_API_URL` и `VITE_HISTORY_API_URL` адресами соответствующих входных точек. Для истории адрес должен принимать путь `/history/merchants/...`, как Traefik на стенде, и разрешать origin фронтенда в CORS. Файл `.env.local` не добавляется в Git.

Панель «История платежей» показывает завершённые платежи продавца из History.Service. Можно задать статус и период создания, затем перейти к следующей странице. Дата начала включается в интервал, дата окончания исключается. Даты вводятся по местному времени браузера и преобразуются в UTC. После завершения новый платёж появляется в истории по мере обработки события Kafka.

## Production-сборка

```powershell
npm ci
npm run build
npm run preview
```

Сборка создаётся в `dist/`. Значения `VITE_*` подставляются во время сборки; секреты в них хранить нельзя.

## Сквозной тест в pull request

При открытии, повторном открытии и обновлении любого PR Frontend CI запускает Chromium на временном стенде Docker Compose внутри GitHub Actions. Стенд собирает React, Payments API, Ledger и эмулятор банка из версии PR. PostgreSQL, Kafka и Redis получают отдельные данные для каждого запуска.

Playwright создаёт платёж на 10 ₽, находит его по UUID и проверяет зачисление суммы за вычетом комиссии. Результат входит в обязательную для успешного `Frontend checks` проверку `Browser end-to-end test`. При ошибке доступны логи контейнеров в этой задаче. После прогона CI удаляет стенд вместе с томами.

Чтобы повторить этот прогон из корня проекта в PowerShell с запущенным Docker Desktop:

```powershell
docker compose -f frontend/e2e/compose.yaml up --build --wait --wait-timeout 240
npm --prefix frontend ci
cd frontend
npx playwright install chromium
$env:E2E_BASE_URL = "http://127.0.0.1:18080"
$env:E2E_EXPECT_CAPTURED = "true"
npm run test:e2e
Remove-Item Env:E2E_EXPECT_CAPTURED
Remove-Item Env:E2E_BASE_URL
cd ..
docker compose -f frontend/e2e/compose.yaml down --volumes --remove-orphans
```

## Ручной запуск на стенде Kubernetes

Сквозной тест отправляет настоящий платёж и запрашивает баланс в указанном стенде. Он создаёт данные в его базах, поэтому запускайте его только против тестового кластера, не против рабочего или общего демонстрационного стенда. Запускайте команды из каталога `frontend/`.

```powershell
npx playwright install chromium
$env:E2E_BASE_URL = "http://localhost:8080"
npm run test:e2e
Remove-Item Env:E2E_BASE_URL
```

Для ручной проверки уже развёрнутой версии через GitHub Actions укажите доступный раннеру адрес тестового стенда в поле `e2e_base_url` в `Frontend CI` → `Run workflow`.

Docker-образ собирается из корня репозитория командой `docker build -t frontend:dev -f frontend/Dockerfile .`. В Kubernetes его обслуживают две реплики непривилегированного NGINX; Traefik направляет `/` на React, а `/payments`, `/balances`, `/invariants` и `/history/merchants` — на сервисы API. Весь стенд доступен по `http://localhost:8080`, браузер обращается к UI и API на одном origin, поэтому отдельное правило CORS для этого сценария не требуется. В CI образ публикуется в `ghcr.io/zr-roman/frontend:<коммит>`, а Argo CD выкатывает его после обновления тега в Kustomize.
