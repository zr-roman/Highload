# Test webhook receiver

**English** | [Русский](README.ru.md)

`webhook-sink` is a test HTTP receiver for webhook delivery. It checks the signature against the raw bytes of the request body and the time window according to the [contract](../../../../docs/webhooks-contract.md). The state is kept in the memory of one process and is lost on a restart; this is not a production service. Access to `GET /received` is not protected, so the receiver should be used only in a private test environment.

## Settings

| Variable | Purpose |
|---|---|
| `SINK_SECRET` | The required test secret for the signature. It is not returned in responses and not written to the log. |
| `SINK_ADDR` | The HTTP server address, `:5600` by default. |
| `SINK_MODE` | `normal` (default), `delay`, `status`, `hang`, `disconnect` or `every`. |
| `SINK_DELAY` | The delay in `delay` mode, for example `500ms` or `2s`; `100ms` by default, 1 hour at most. |
| `SINK_STATUS` | The response code in `status` mode, from 400 to 599; 503 by default. |
| `SINK_RETRY_AFTER` | An optional `Retry-After` header value for 429 and 503 responses. |
| `SINK_FAIL_EVERY` | In `every` mode, every k-th verified request gets a 503; k = 2 by default. |

`normal` returns 204; `delay` postpones the successful response; `status` returns the given error; `hang` waits for the request to be canceled; `disconnect` closes the connection without a response. In the failing modes the event is not stored as accepted. With `every`, the counter is common to all correctly signed requests, not separate per merchant.

`POST /webhook` accepts JSON of up to 1 MiB and requires the three signature headers. The `eventId` in the body must match `Webhook-Id`. An invalid signature or a timestamp outside the allowed window, too old or too far in the future, gives a 401, an invalid body a 400. `GET /received` returns the number of correctly signed attempts and the accepted events with the number of deliveries and duplicates; invalid signatures are not included in the attempt counter. The order of events in the response is not guaranteed. `GET /healthz` checks that the HTTP server is working.

For the smoke test in a private test environment, the setting `SINK_ALLOW_TEST_SECRETS=true` enables the test methods `PUT` and `DELETE /__test__/secrets/{merchantId}`. PUT accepts JSON with a `secret` field: the sink then checks this merchant's events with a separate secret, without changing the common `SINK_SECRET`; DELETE removes the record from memory. Secrets are not returned in responses. These methods have no authentication, so the mode is off by default and allowed only for a test sink inside a trusted environment; it must not be exposed to the outside.

## Running locally

From the repository root in PowerShell:

```powershell
cd E:\Projects\Highload\src\webhook-service
$env:SINK_SECRET = "whsec_local_test"
go run ./cmd/webhook-sink
```

Leave this window open. In another window, create and send a signed event:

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

The expected result is a 204 response and one event. Repeat `Invoke-WebRequest` within five minutes and request `/received` again: `duplicates` will increase. After five minutes the timestamp and the signature have to be generated again. Stop the receiver with `Ctrl+C`.

For another mode, set the variables before starting. For example:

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

The image runs without root. Backend CI builds and publishes `ghcr.io/zr-roman/webhook-sink` after the checks succeed, and then updates the tag in Kustomize. Publishing also includes a Trivy check, a signature and an SBOM.

## Checking in k3d

After pushing the changes and once Backend CI has finished, wait for the CI commit with the image tag and for Argo CD to synchronize. Until there is a published tag, the pod may be in `ImagePullBackOff`.

```powershell
kubectl -n argocd get application highload
kubectl -n highload rollout status deployment/webhook-sink --timeout=180s
kubectl -n highload get pods -l app.kubernetes.io/name=webhook-sink
kubectl -n highload get service webhook-sink
kubectl -n highload get deployment webhook-sink -o jsonpath='{.spec.template.spec.containers[0].image}'
kubectl -n highload port-forward service/webhook-sink 15600:5600
```

In another window:

```powershell
Invoke-WebRequest http://localhost:15600/healthz
Invoke-RestMethod http://localhost:15600/received
```

To check the signature, use the commands from "Running locally", replacing port `5600` with `15600`. The configuration in the manifest uses the public test value `whsec_local_test`; it is not a merchant's secret and must not be used for real notifications. The network policies allow access to the receiver only from `webhook-service`; a test through `kubectl port-forward` goes separately. The receiver keeps events in the memory of a single replica and loses them on a restart.
