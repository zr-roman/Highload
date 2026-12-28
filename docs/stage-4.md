# Stage 4: the antifraud service and the saga

**English** | [Русский](stage-4.ru.md)

**Status: functional scope complete; load targets not confirmed.** [All stages](../README.md#stages).

The functional scope has been accepted: the antifraud service, the saga with compensation, and verified recovery and failure scenarios. This decision does not confirm the original load targets and does not mean that the system is ready for production. Load checks, latency diagnostics and restoring end-to-end tracing remain a separate [task 13](backlog.md#13-load-criteria-and-antifraud-diagnostics); the comparison of transports is [task 10](backlog.md).

Still unconfirmed are the antifraud p99 ≤ 20 ms at 1000 checks/s and the load matrix with a hot merchant and the antifraud service. The causes of Redis timeouts and lost spans are not fully established. A like-for-like comparison of HTTP and gRPC is not finished: HTTP remains the default mode and gRPC is experimental.

Done: the [antifraud in Python](../src/antifraud-service) (FastAPI, a velocity rule on counters in Redis, a limit on concurrent checks, Redis and Sentinel clients without retries), cancellation of the authorization (void) in the [bank emulator](../src/bank-emulator), the `authorized` and `voided` statuses, the antifraud service and void clients in Payments.Api, a saga orchestrator with compensation (the antifraud service denied the payment after the bank's approval, hence a void) and fail open below 500 ₽, continuation of the saga during recovery (a pause only when the antifraud service's breaker is open), a status diagram ([payment statuses](../README.md#payment-statuses)), saga metrics, a "Saga" row on the dashboard and three alerts with tests in CI ([docs/observability.md](observability.md)). 

Saga drills in the Kubernetes cluster ([load/SagaDrill](../load/SagaDrill)): payments denied by the antifraud service end up canceled; with the service stopped, small payments go through without a check, large ones wait, and the alerts fire and clear; without Redis the limiter switches to the local limit and payments are accepted; with a zero antifraud limit and Payments.Api pods killed in the middle of the load, no large payment was captured, and recovery carried the abandoned sagas through to cancellation, which the bank confirms as well ([report](load-testing.md#stage-4-saga-drills-in-the-kubernetes-cluster)). 

The matrix with the antifraud service (`--antifraud`): the laptop does not have enough CPU for run 3. Even with a stub the platform takes about 7 of 8 logical cores, and with the real service its circuit breaker keeps opening and closing; the plan's criterion is not met. The short runs at 150 payments/s on 10 December did not meet the thresholds either, the causes of the timeouts are not established, and a comparable series remains open ([report](load-testing.md#stage-4-the-matrix-with-the-antifraud-service)).

## Addendum: HTTP and gRPC in the antifraud service

[Comparison of HTTP and gRPC for the antifraud service](antifraud-grpc-plan.md): both transports are implemented and checked for compatibility. There are no comparable load results on the laptop yet for choosing a transport; two short runs on 10 December did not meet the thresholds and do not replace a paired series. Details are in [task 10](backlog.md).

## Measurement results

On 13 December the antifraud service's own telemetry was checked in a [short diagnostic run](load-testing.md#diagnostics-of-telemetry-and-antifraud-timeouts-13-december-2026). It showed Redis errors and overload in the antifraud service, canceled client calls and payments without a decision. Under a repeated load, a separate client inside the pod reproduced Redis read and connect timeouts; the causes of the handler's own errors cannot be told apart unambiguously from its combined metric. The panel did not find the traces that were checked, and the logs showed dropped and duplicated spans ([details](load-testing.md#repeated-diagnostics-of-redis-and-the-saved-traces)). An end-to-end trace through the antifraud service and Redis on Kubernetes remains unconfirmed.

After the metrics of Redis error types and operations were deployed, two short [diagnostic runs](load-testing.md#checking-the-redis-error-metrics-under-load-13-december-2026) were made. Both had dropped iterations; the counters showed mostly timeouts on `decision_get`, and also on `velocity` and `decision_set`, and a connection error was recorded in the second run. This narrows the search but does not identify the source of the delay inside Redis, the network or the client. The cause of the instability and end-to-end tracing remain open.

The antifraud service in the [load-testing.md](load-testing.md) report:

- In a direct measurement on one particular laptop, four antifraud processes at 600 checks per second showed a p99 of 6 ms. The result does not determine the limit of the service on other hardware and does not replace a check in the payment scenario.
- On the payment path in the Kubernetes cluster, an attempt budget of 50 ms left 30–92% of checks without a decision. Under load a check answers more slowly, and over HTTP/1.1 every canceled attempt closes the connection. With a budget of 150 ms per attempt and 400 in total, 0.1% are left without a decision.
- Saga drill: the antifraud service was stopped for 450 seconds under load. Only payments under 500 ₽ went through without a check, and no large payment was captured without its decision. Both alerts fired 332 seconds after the stop. `PaymentsStuckInAuthorized` can fire once the oldest waiting payment is 330 seconds old, so with a payment that was already waiting it would fire sooner ([an example](load-testing.md#recovery-after-the-antifraud-service-comes-back)). The failure of one preflight check was caused by the circuit breaker in Payments.Api: failures of the antifraud service with a Redis timeout of 20 ms had opened it.
