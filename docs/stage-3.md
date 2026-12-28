# Stage 3: the hot merchant

**English** | [Русский](stage-3.ru.md)

**Status: done.** [All stages](../README.md#stages).

Ledger chaos tests: a restart under load and lost offset commits ([tests](testing.md)); metrics of lag and skew per partition ([metrics](observability.md#metrics-and-lag-in-the-local-cluster)); a "hot merchant", one that sends 90% of all payment requests, through the whole system: a limiter that survives a Redis failure, merchant quotas, and a dedicated bank pipeline and a salted key for a large merchant. The "before" and "after" numbers are in the [report](load-testing.md), section "Stage 3". The velocity rule in the antifraud service was done at stage 4.

## Measurement results

Stage 3 in the [load-testing.md](load-testing.md) report, a hot merchant with 90% of the payments:

- The limiter protects the others: at 1500 per second their p99 = 126 ms against 758 without the limiter. After step 4a a Redis failure no longer lifts the limit: 0 above the limit in all 15 runs; before it, up to 37,036.
- The result: with a quota of 1000 per second the hot merchant gets a 429 only above the quota, and the others do not notice it: p99 is 209 ms against 202 under an even load of the same volume, the lag of the other partitions is 92 against 92, and 0 payments go above the limit.
- When the bank failed for one merchant, 99.9% of the other merchants' requests were answered with a 202 if the circuit breaker was shared, and 0% if the large merchant had a dedicated pipeline.
- A second Ledger instance does not help a hot merchant: its partition belongs entirely to one instance. With the key salt, the Ledger writes a hot merchant's payments as fast as an even load: 627 payments per second against 346 with a slow writer.
