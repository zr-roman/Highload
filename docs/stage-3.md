# Stage 3: the hot merchant

**English** | [Русский](stage-3.ru.md)

**Status: done.** [All stages](../README.md#stages).

Ledger chaos tests: a restart in the middle of a load and lost offset commits ([tests](testing.md)); metrics of lag and skew per partition ([metrics](observability.md#metrics-and-lag-on-the-local-stand)); a "hot merchant" through the whole system: a limiter that survives a Redis failure, merchant quotas, and a dedicated bank pipeline and a salted key for a large merchant. The "before" and "after" numbers are in the [report](load-testing.md), section "Stage 3". The velocity rule in the antifraud was done at stage 4.

## Measurement results

Stage 3 in the [load-testing.md](load-testing.md) report, a hot merchant with 90% of the payments:

- The limiter protects the others: at 1500 per second their p99 = 126 ms against 758 without the limiter. After step 4a a Redis failure no longer lifts the limit: 0 above the limit in all 15 repeats; before it, up to 37,036.
- The result: with a quota of 1000 per second the hot merchant gets a 429 only above the quota, and the others do not notice it: p99 is 209 ms against 202 under an even load of the same volume, the lag of the other partitions is 92 against 92, and 0 payments go above the limit.
- With a shared circuit breaker, a bank failure for one merchant gave the others 99.9% of 202 responses; with a dedicated pipeline for the large merchant, 0%.
- A second Ledger instance does not help a hot merchant: its partition belongs entirely to one instance. With the key salt, a hot merchant is written as fast as an even load: 627 payments per second against 346 with a slow writer.
