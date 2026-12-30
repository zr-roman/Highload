# Scope of the first version of the React frontend

**English** | [Русский](frontend-scope.ru.md)

## Purpose

A UI for demonstrating the payments platform and testing it by hand. The users are developers and testers in a private test environment. The frontend calls the HTTP API and does not access PostgreSQL, Kafka or Redis directly.

This is not a UI for a real buyer or merchant: the current API has no user authentication or authorization.

## What the first version includes

### 1. Create a payment and see the result

- The form takes a merchant ID and an amount in roubles. The currency is fixed: RUB.
- Bank card details are not requested: the current API does not accept them.
- Before sending, the amount is converted to kopecks; the API accepts a positive amount of up to 1 billion roubles.
- The frontend sends `POST /payments` with a new unique `Idempotency-Key` and the fields `merchantId`, `amount` (in kopecks), `currency`.
- After the response it shows the payment ID, the merchant, the amount, the currency, the fee, the creation time and the status.
- On `202 Accepted` it shows "Обрабатывается" (Processing) and polls `GET /payments/{id}` once a second for up to 30 seconds. Polling stops earlier at a final status: `captured`, `declined` or `voided`. With `created` and `authorized` the payment is considered unfinished; after 30 seconds it can be checked again with the "Обновить статус" (Refresh status) button.
- When a payment is sent again, the UI reuses its idempotency key until the outcome is known: a successful response, a `400` or a `422`. After a network error, a timeout, a `429`, a `409`, any other `4xx` or a `5xx` the key is kept. Each unfinished payment (merchant, amount, currency) has its own key, so paying another one does not lose it.
- If the fields hold a payment whose outcome is unknown, the form says so and offers two actions: "Повторить попытку" (Retry) sends the same key, "Создать новый платёж" (Create a new payment) takes a new one and warns that there may be two payments.

### 2. Find a payment by ID

- A field for the payment UUID and a "Найти по ID" (Find by ID) button.
- The request `GET /payments/{id}`.
- It shows the same details and status as after creation.
- Separate UI states: loading, payment not found (404), invalid ID and network error.

### 3. See a merchant's balance

- A merchant ID field and a "Показать баланс" (Show balance) action.
- The request `GET /balances/merchants/{merchantId}`.
- It shows the merchant ID and the balance in roubles, correctly converted from kopecks.
- If the Ledger has not created the account yet, show an empty balance as a separate, clear state (the API may return 404).

### 4. See the platform fees

- The "Показать комиссии" (Show fees) action requests `GET /balances/platform-fees` from the Ledger.
- Show the accumulated fee balance in roubles.
- On a Ledger error, show a clear message and let the user repeat the request.

### 5. Check the integrity of the Ledger journal

The "Диагностика Ledger" (Ledger diagnostics) link opens the `/diagnostics` page. The "Проверить журнал" (Check the journal) button runs a single `GET /invariants` request. The screen shows the number of processed payments, the number of payments with unbalanced postings, the number of payments with a number of postings other than three, the number of payments with a posting of the wrong sign, the number of payments with postings but without a mark as processed, the number of accounts with a name of an unknown format, the number of rejected events nobody has sorted out, the number of accounts with discrepancies, the total balance and the result of the check. With an old Ledger version that lacks the newer fields, the screen says that there is no data for them.

## General requirements

- Show API errors as clear text; for a `429` response, take `Retry-After` into account.
- Do not create another payment automatically after an ambiguous network error.
- Display amounts in roubles with two decimal places; store and pass internal values in kopecks.
- Set the addresses of the Payments API and the Ledger through the environment configuration. Do not hard-code them in components.
- For local development, allow only the address of the frontend dev server in CORS. In Kubernetes, serve the UI through the common entry address and route API requests to the corresponding services.
- The UI is intended only for a private test environment as long as the API does not check the user's identity and permissions.

## Not included in the first version

- A history or list of payments in the UI. The Payments API has had a list since stage 5 (`GET /merchants/{id}/payments`, pages by the `nextCursor` cursor), but the first version of the UI did not show it. The current version has a history panel ([frontend/README.md](../frontend/README.md)). Do not load the history by iterating over IDs.
- Registration, sign-in, user roles and merchant management.
- Entering card details, refunds and manual status management.
- Administrative dashboards with Prometheus/Grafana metrics; that is a UI separate from the telemetry of the platform.

## Definition of done for the scope

The UI for the five scenarios of the first version is implemented in `frontend/src/App.tsx` and `frontend/src/LedgerDiagnostics.tsx`. The HTTP calls are collected in `frontend/src/api.ts`. Local CORS is configured for the Vite addresses in `appsettings.Development.json` of both APIs. In Kubernetes the UI and the API are available through a common entry address.
