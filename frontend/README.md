# React frontend of the payments platform

**English** | [Русский](README.ru.md)

A React and TypeScript UI for testing the payment scenarios by hand. The scenarios and their behavior are described in [`docs/frontend-scope.md`](../docs/frontend-scope.md).

## Requirements

- Node.js 26 with its npm. The version is set in `engines` of `package.json`, CI reads it from there; on another major version `npm ci` stops with `EBADENGINE` (`engine-strict` in `.npmrc`). To move to the next one, change `engines`, `@types/node` and the image in `Dockerfile` together.

## Running locally (PowerShell)

```powershell
Copy-Item .env.example .env.local
npm ci
npm run dev
```

Vite prints the address of the local dev server on port 5173. By default Vite proxies `/payments`, `/balances`, `/invariants` and `/history` through Traefik to `VITE_API_PROXY_TARGET` (`http://localhost:8080`), so that local development does not depend on the CORS settings of APIs that are already running. If you need to call the API from the browser directly, fill in `VITE_PAYMENTS_API_URL`, `VITE_LEDGER_API_URL` and `VITE_HISTORY_API_URL` with the addresses of the corresponding entry points. For the history, the address must accept the path `/history/merchants/...`, like Traefik in the cluster, and allow the frontend's origin in CORS. The `.env.local` file is not added to Git.

The "История платежей" (Payment history) panel shows a merchant's finalized payments from History.Service. You can filter them by status and creation date and go to the next page. The start of the interval is inclusive and the end is exclusive. Dates are entered in the browser's local time and converted to UTC. After it finishes, a new payment appears in the history once the Kafka event has been processed.

## Production build

```powershell
npm ci
npm run build
npm run preview
```

The build is created in `dist/`. The `VITE_*` values are substituted at build time; they must not hold secrets.

## End-to-end test in a pull request

When any PR is opened, reopened or updated, Frontend CI starts Chromium in a temporary Docker Compose environment inside GitHub Actions. It is built from React, the Payments API, the Ledger and the bank emulator from the PR version. PostgreSQL, Kafka and Redis get separate data for every run.

Playwright creates a payment of 10 ₽, finds it by UUID and checks that the amount minus the fee was credited. The result is part of the `Browser end-to-end test` check, which is required for `Frontend checks` to succeed. On an error, the container logs are available in this job. After the run CI deletes the environment together with its volumes.

To repeat this run from the project root in PowerShell with Docker Desktop running:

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

## Running the end-to-end test by hand against Kubernetes

The end-to-end test sends a real payment and requests a balance at the specified address. It creates data in the databases there, so run it only against your own test cluster, not against a production or shared environment. Run the commands from the `frontend/` directory.

```powershell
npx playwright install chromium
$env:E2E_BASE_URL = "http://localhost:8080"
npm run test:e2e
Remove-Item Env:E2E_BASE_URL
```

To check an already deployed version by hand through GitHub Actions, put an address of the test cluster that the runner can reach into the `e2e_base_url` field in `Frontend CI` → `Run workflow`.

The Docker image is built from the repository root with `docker build -t frontend:dev -f frontend/Dockerfile .`. In Kubernetes it is served by two replicas of an unprivileged NGINX; Traefik routes `/` to React, and `/payments`, `/balances`, `/invariants` and `/history/merchants` to the API services. The whole platform is available at `http://localhost:8080`, and the browser reaches the UI and the API on one origin, so this scenario needs no separate CORS rule. In CI the image is published to `ghcr.io/zr-roman/frontend:<commit>`, and Argo CD rolls it out after the tag is updated in Kustomize.
