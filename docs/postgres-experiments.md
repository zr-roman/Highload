# Study: PostgreSQL under load on a laptop

**English** | [Русский](postgres-experiments.ru.md)

Before writing the payment service, I measured the maximum write throughput of PostgreSQL on my laptop and worked out what keeps it from sustaining a steady load. The built-in pgbench scenario (TPC-B) is essentially a bank transfer: update an account, a teller and a branch, and write the operation to the history. So the conclusions carry over directly to the payment service.

## Test setup

| | |
|---|---|
| Laptop | HP Laptop 14-cf0xxx |
| Processor | Intel Core i5-8250U: 4 cores / 8 threads, 15 W; holds ~2.27 GHz under sustained load |
| Memory | 24 GB |
| Disk | SSD 256 GB |
| OS | Windows 11 |
| DBMS | PostgreSQL 15.12, installed natively (not in Docker); `shared_buffers` = 1 GB, other parameters at their defaults |
| Load | pgbench 15.12 on the same machine, the TPC-B scenario, scale 20 (2 million accounts, 200 tellers, 20 branches), 16 clients, 4 threads |

The rows of `pgbench_branches` are hot: all 16 clients constantly update the same 20 rows. In the payment service the balance row of a large merchant behaves the same way.

## Baseline

| Run | Duration | TPS | Average latency |
|---|---|---|---|
| 19 Oct | 120 s | 3117 | 5.1 ms |
| 19 Oct, rerun | 300 s | 3140 | 5.1 ms |
| 20 Oct, recreated database | 300 s | 3259 | 4.9 ms |

**Result:** about 3100–3300 write transactions per second with a latency of ~5 ms. As it turned out later, this is the ceiling of this particular scenario with hot rows, not of the hardware (experiment 4).

Notes on the method:
- The spread between identical runs is 5–6%. I treat any smaller difference as noise.
- For the first 10–20 seconds the processor runs in turbo boost (4000+ tps). When calculating averages I discard these intervals as warm-up.

## Experiment 1. Where the periodic TPS dips come from

**Observation.** About once every 100 seconds TPS dropped by 12–21%, and the latency spread roughly doubled.

**Hypotheses:**
1. **Processor throttling** is ruled out: the frequency stayed at ~2.27 GHz for the whole run.
2. **A checkpoint** is not the main cause: a checkpoint triggered by the WAL volume started at second 169 and may have deepened the second dip, but the first and the third happened without it.
3. **Background work of autovacuum.**

**Method.** I turned on autovacuum logging, reset what had accumulated before the run and matched the time of the run against the server log:

```sql
ALTER SYSTEM SET log_autovacuum_min_duration = 0;
SELECT pg_reload_conf();
CHECKPOINT;
```

```powershell
Get-Date; pgbench -U postgres -c 16 -j 4 -T 300 -P 10 pgbench_test
```

**Result.** All three dips coincided with autoanalyze runs on the large table `pgbench_accounts`:

| TPS dip | Autoanalyze `pgbench_accounts` | Dead row versions in `pgbench_branches` that VACUUM cannot remove yet |
|---|---|---|
| 70–90 s, minimum 2569 | 59–87 s (28.8 s) | 56,796 |
| 180–190 s, minimum 2868 | 159–188 s (28.3 s) | 60,933 |
| 270–300 s, minimum 2604 | 260–298 s (38.1 s) | 57,509 |

Outside these windows there were mostly dozens of such versions, and occasionally thousands or more: right after the analysis finished and during short analyses of `pgbench_history`.

![Experiment 1](img/exp1-autoanalyze.png)

**The mechanism:**
1. Every UPDATE creates a new version of the row (MVCC). The old version can be removed only when no transaction can see it any more.
2. ANALYZE holds a data snapshot for as long as it works, here 28–38 seconds. While it runs, vacuum cannot remove a single version that became dead after it started, in any table.
3. Hot rows suffer the most. The 20 rows of `pgbench_branches` are updated ~3000 times per second, and dead versions pile up by the tens of thousands. In 5 minutes a table of 20 rows grew from 19 to 513 pages, about 4 MB.
4. Every UPDATE of a hot row has to make its way through the dead versions, and TPS falls. The analysis ends, vacuum cleans up, and TPS recovers.

**Why once every ~100 seconds.** Autoanalyze is triggered after 50 + 10% × 2 million ≈ 200,000 changed rows. At ~3100 updates per second that is ~65 seconds, plus ~30 seconds for the analysis itself.

**Confirmation.** The effect was reproduced on 20 Oct on a recreated database (dips at 80–100 and 190–220 s). The mechanism is independently confirmed by experiment 2: keeping a snapshot open manually causes the same slowdown.

## Experiment 2. A long transaction

**Hypothesis.** If the cause is a held snapshot, then any long transaction will have the same effect, even if it writes nothing and blocks nothing.

**Method.** During a pgbench run, I open a transaction in a second psql window and hold it:

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT 1;
-- wait 1–2 minutes
COMMIT;
```

**Result:**

| Run | Transaction open | TPS: before → minimum | Latency: before → maximum |
|---|---|---|---|
| 19 Oct | 80–150 s (~70 s) | 3290 → 2090 (−37%) | 4.9 → 7.7 ms |
| 20 Oct | ~85–225 s (~140 s) | 3330 → 1260 (−62%) | 4.8 → 12.8 ms |
| 20 Oct, recreated database | 70–180 s (110 s) | 3490 → 1930 (−45%); ~2030 on average (−42%) | 4.6 → 8.3 ms |

![Experiment 2](img/exp2-long-transaction.png)

Conclusions:
- A transaction that neither writes nor blocks reduced write throughput by 37 to 62%.
- The longer it hangs, the stronger the degradation: TPS drops with every 10-second interval. On the recreated database it settled at ~−42%.
- The system recovers 10–15 seconds after `COMMIT`.

**Diagnostics.** The culprit is visible in `pg_stat_activity`:

```sql
SELECT pid, state, now() - xact_start AS xact_age, backend_xmin
FROM pg_stat_activity
WHERE backend_xmin IS NOT NULL
ORDER BY xact_start
LIMIT 5;
```

During the experiment the first row was my session: `idle in transaction`, 1 min 44 s old, with `backend_xmin` about 213,000 transactions behind the active sessions. This query is a ready basis for a metric and an alert.

## Experiment 3. Protection: idle_in_transaction_session_timeout

**A trap.** The first attempt did not work:

```sql
ALTER DATABASE pgbench_test SET idle_in_transaction_session_timeout = '15s';
```

A database-level setting applies only to new connections, and the session with the transaction had been opened earlier, so it hung for more than two minutes. It will be the same with the Npgsql connection pool: physical connections that are already open will not see the change. So the service sets the limit in the connection string: `Options=-c idle_in_transaction_session_timeout=15s`.

**Method.** Three runs on a recreated database, the same scenario, a `CHECKPOINT` before each:
1. Without a parallel transaction.
2. The transaction is open from second 70 to second 180.
3. The transaction is opened at second 70, but `SET idle_in_transaction_session_timeout = '15s';` was run in the session beforehand.

**Result:**

| Run | Final TPS | Average latency | Latency spread | Worst 10-second interval |
|---|---|---|---|---|
| Without a transaction | 3259 | 4.90 ms | 5.6 ms | 2408 tps (210 s) |
| Transaction 70–180 s, no timeout | 2976 | 5.37 ms | 6.1 ms | 1930 tps (160 s) |
| Transaction from 70 s, 15 s timeout | 3446 | 4.64 ms | 3.2 ms | 2917 tps (180 s) |

![Experiment 3](img/exp3-timeout.png)

Conclusions:
- Without the timeout TPS fell by ~42% and stayed there until `COMMIT`.
- With the timeout Postgres cut off the hung session after 15 seconds. The dip at seconds 90–100 was about −11%, less than an ordinary autoanalyze dip in the baseline run at about the same time (−19%).
- The run with the timeout was even faster than the baseline (3446 against 3259 tps), but this is within the noise between runs.

## Experiment 4. The cost of hot rows

**Observation.** To see what limits the standard run, I sampled the waits of the active sessions several times:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM pg_stat_activity
WHERE state = 'active' AND backend_type = 'client backend'
GROUP BY 1, 2
ORDER BY 3 DESC;
```

In a typical snapshot 9 out of 11–12 active sessions were waiting for a row lock (`Lock` / `tuple` and `Lock` / `transactionid`), and only 2–3 were working. There were no disk waits (`IO`), and `LWLock` appeared only occasionally. According to `pg_locks`, the queue was on `pgbench_branches`.

**Hypothesis.** The ceiling of ~3100 tps is set neither by the disk nor by the processor but by hot rows: 16 clients update just 20 rows of `pgbench_branches`, and a row lock is held until COMMIT.

**Method.** The "everyone pays one merchant" scenario is the built-in TPC-B in which the branch number is always 1 ([`bench/hot-merchant.sql`](../bench/hot-merchant.sql)). First I compared three scenarios with 16 clients, then ran the scenario with one hot row with 4, 16 and 32 clients. There was a `CHECKPOINT` before every run, and before the runs with 4 and 32 clients the tables were also recreated.

```powershell
pgbench -U postgres -N -c 16 -j 4 -T 120 -P 10 pgbench_test
pgbench -U postgres -f bench\hot-merchant.sql -c 16 -j 4 -T 120 -P 10 pgbench_test
```

**Result 1. How many hot rows (16 clients)**

| Scenario | Hot rows | TPS | Average latency | Latency spread |
|---|---|---|---|---|
| No hot rows (`-N`) | 0 | 4649 | 3.4 ms | 5.8 ms |
| Standard TPC-B | 20 | ~3170, average of three runs | 4.9–5.1 ms | 4.3–5.6 ms |
| One merchant | 1 | 1550 | 10.3 ms | 12.1 ms |

The clean comparison is 20 rows against one: the work is the same, and the throughput halves. `-N` lacks two UPDATEs out of five commands, so part of the gain there is simply explained by less work.

With one hot row, the part of the transaction from the UPDATE of that row to COMMIT runs strictly one at a time: each transaction waits for the previous one to commit. So the lock is held for ~0.65 ms (1 / 1550). This is the rest of the transaction after the UPDATE: the INSERT into the history, the COMMIT and two round trips from the client to the database.

**Result 2. How many writers on one hot row**

| Clients | TPS | Average latency | Latency spread |
|---|---|---|---|
| 4 | 2105 | 1.9 ms | 0.37 ms |
| 16 | 1550 | 10.3 ms | 12.1 ms |
| 32 | 1524 | 21.0 ms | 23.0 ms |

![Experiment 4](img/exp4-hot-rows.png)

Conclusions:
- Contention for a hot row hurts. Four clients completed 36% more transactions than sixteen, with a latency 5 times lower and a spread more than 30 times lower.
- Beyond 16 clients the throughput does not grow, while the latency grows in proportion to the number of clients: in a closed loop latency ≈ clients / TPS (32 / 1524 ≈ 21 ms). Every extra client only adds waiting.
- The likely reason for the gain with 4 clients: there are no more processes than logical cores, so the lock holder does not wait for the processor and the queues for the row are short. The lock is held for less time, and the row lets more transactions through.

## Experiment 5. A Ledger prototype: an UPDATE per payment vs. batches

**Hypothesis.** If balances are updated on every payment, the clearing and fee accounts, which every payment touches, become hot rows for the whole system, and the throughput hits their ceiling from experiment 4. If each partition has one writer with its own sub-accounts, and postings are written in batches, there are no queues for rows, and one commit serves a hundred payments.

**Method.** The schema is [`bench/ledger-setup.sql`](../bench/ledger-setup.sql): 10,000 merchants, sub-accounts for clearing and fees, an INSERT-only journal of postings, amounts in kopecks. A payment is three postings: clearing, the merchant and a 2% fee. Merchants are chosen with a skew: with 8 partitions the largest merchant of a partition gets about 17% of its payments.

- [`bench/ledger-per-payment.sql`](../bench/ledger-per-payment.sql) is the naive variant. One payment is one transaction with three balance UPDATEs; the shared clearing and fee accounts are updated last.
- [`bench/ledger-batched.sql`](../bench/ledger-batched.sql): each pgbench client plays the consumer of one partition with its own merchants and its own sub-accounts, so two clients never touch the same balance row. One transaction is 100 payments: the postings in one INSERT and one UPDATE for each merchant in the batch.
- [`bench/ledger-check.sql`](../bench/ledger-check.sql) checks the invariants after a run: the postings of every payment add up to zero, every balance equals the sum of its postings, and the sum of all balances is zero.

Before every run the journal tables were recreated and a `CHECKPOINT` was performed; the runs lasted 60 seconds:

```powershell
pgbench -U postgres -n -f bench\ledger-per-payment.sql -D partitions=8 -c 16 -j 4 -T 60 -P 10 pgbench_test
pgbench -U postgres -n -f bench\ledger-batched.sql -D partitions=8 -D batch=100 -c 8 -j 4 -T 60 -P 10 pgbench_test
```

**Result:**

| Variant | Writers | Payments per second | Average latency | Latency spread |
|---|---|---|---|---|
| An UPDATE per payment | 16 | 1,780 | 9.0 ms per payment | 9.5 ms |
| An UPDATE per payment | 4 | 2,073 | 1.9 ms per payment | 0.5 ms |
| Batches of 100 | 8 | 52,091 | 15.4 ms per batch | 14.5 ms |
| Batches of 100 | 4 | 58,161 | 6.9 ms per batch | 64.7 ms |

In all four runs all three checks return zero; the last run has about 3.5 million payments and 10.5 million postings.

![Experiment 5](img/exp5-ledger-batching.png)

Conclusions:
- Batches with one writer per partition gave 25–33 times more payments per second at the stage of writing to the journal, on the same machine and the same database: about 2,000 against 52,000–58,000.
- The naive variant hit the hot row ceiling from experiment 4: 1,780 and 2,073 payments per second against 1,550 and 2,105 transactions in the "one merchant" scenario. The hot rows here are the clearing and fee accounts.
- The bottleneck moved. With 4 writers the batches gave 68,000–82,000 payments per second for the first 30 seconds, then the throughput fell to 29,000–54,000 and the latency spread grew to 188 ms. The likely cause is the disk: in a minute the run wrote about 0.9 GB of postings plus WAL to an almost full SSD. This is the next hypothesis to check.

**Important: this is the throughput of one stage, writing to the journal, not of the whole service.** In the batched variant the payments are generated right in the database (`generate_series`) and do not go through the network, HTTP or Kafka. The throughput of the whole service is set by its slowest stage, and on this laptop that will not be the Ledger. The experiment shows something else: with batches the Ledger has several times more throughput than it needs and does not become the bottleneck.

Other limitations of the prototype: the load between consumers is even, although in real life the partition with the largest merchant is loaded more; the latency in the batched variant refers to the whole batch, and in a real consumer the time to fill the batch is added to it.

## What follows from this for the payment service

The balances of merchants and the platform's fee account are hot rows just like `pgbench_branches`. So the design includes:

- **One writer per hot account, and batches.** Postings are INSERT only (append-only). The balance of a merchant and the clearing and fee accounts are updated only by the consumer of the corresponding Kafka partition: one UPDATE per batch of events instead of one per payment. The prototype showed the difference at the stage of writing to the journal: 1,780–2,073 payments per second with an UPDATE per payment against 52,000–58,000 with batches (experiment 5).
- **The hot row goes last in the transaction**, in the same round trip to the database as COMMIT: the shorter the lock is held, the higher the ceiling of the row.
- **A small connection pool.** For contending writes a large pool adds latency, not throughput. By default Npgsql allows up to 100 connections; I choose the pool size by measuring.
- **No external calls inside a database transaction.** A typical trap in .NET: `BeginTransactionAsync` → `await` an HTTP request to the antifraud service or the payment gateway → `CommitAsync`. While we wait for the response, the transaction holds a snapshot, and if it has already updated a hot row, its lock too. Interaction with external systems goes through the outbox and the saga.
- **A limit on hung transactions:** `idle_in_transaction_session_timeout` in the connection string, not only at the database level.
- **A metric and an alert on the age of the oldest transaction** from `pg_stat_activity`.
- **Reports and analytics are kept off the main database.**
- **Special attention to autovacuum and autoanalyze of large tables:** their work itself holds back the horizon and affects hot rows.

## Next steps

- A control run with autovacuum turned off on `pgbench_accounts`, to finally confirm the cause of the dips in experiment 1.
- The read ceiling (`pgbench -S`) and the effect of prepared statements (`-M prepared`).
- The new bottleneck of the batches: check with the checkpoint log and the `IO` waits whether it is the disk, and repeat the run with 4 writers after freeing space on the SSD.
- The batch size: `batch=10` and `batch=1000`, a trade-off between throughput and latency.
- A prototype of the Payments API writes: two transactions per payment against micro-batches. With batches in the Ledger the next ceiling of the system is the Payments API: without hot rows the database gives ~4,600 transactions per second, that is roughly ~2,300 payments at two transactions per payment.
- The order of commands: move the UPDATE of the hot row to the end of the transaction and measure the effect.
- Choosing the pool size: a run without hot rows (`-N`) with 4, 8, 16 and 32 clients.
- The lower part of the curve for a hot row: 1 and 2 clients.
- Tuning `max_wal_size` and the autovacuum parameters.

## How to reproduce

The PostgreSQL port on the laptop is 5433.

```powershell
$env:PGPORT = "5433"
createdb -U postgres pgbench_test
pgbench -U postgres -i -s 20 pgbench_test
psql -U postgres -d pgbench_test -c "CHECKPOINT;"
Get-Date; pgbench -U postgres -c 16 -j 4 -T 300 -P 10 pgbench_test
```
