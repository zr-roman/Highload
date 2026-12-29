# Stage 7: the payment intake ceiling

**English** | [Русский](stage-7.ru.md)

**Status: complete for the laptop setup on 30 Dec 2026.** Payment intake sustains 2000 payments per second instead of 750, in 3 runs out of 3, with a median p99 of 230 ms ([the final series](load-testing.md#stage-7-the-final-series)). The knee was not found: 2000 is the top rate tested. The antifraud service in these series is a stub.

How it got there. Tasks 1 (Matrix) and 2 (the baseline: 750 payments per second, [report](load-testing.md#stage-7-the-baseline-before-the-changes)) are done. The experiment with `No Reset On Close` (task 2a) was carried out, and the setting is on. The batched insert (task 3) is on, and the mandatory target is met: 1000 payments per second in 3 runs out of 3. The experiment with `synchronous_commit` (task 4) was carried out, and the setting was left off. Writing transitions in batches (task 5) is on, and 1250 per second is met in 3 runs out of 3. The experiment with a relay pause (task 5a) was carried out, and the pause was left off: 1500 per second, the desired goal of the stage, is met in 3 runs out of 3 without it. Parallel journal writers (task 6) are done: a slow partition no longer holds up the others. On partition revocation the batch being written gets up to 2 s to finish (task 7). The trace of a payment goes through Kafka to the journal (task 8), with no visible effect on the CPU time per payment (task 9). [All stages](../README.md#stages).

The goal: to raise the knee of payment intake on this laptop by reducing the CPU time per payment in PostgreSQL and in Payments.Api, with the journal keeping up at the new ceiling. Every change is checked by a "before and after" pair on the same machine, and its cost (latency, guarantees, complexity) is recorded next to the gain.

The stage was chosen on 21 Dec 2026 from three options (the intake ceiling, settlements with merchants, final measurements on a cloud VM). The reason: it is the only option that can be measured reliably on a laptop under the [laptop rule](backlog.md#the-laptop-rule-for-load-tasks), and it closes items 1, 4, 6 and 8 of the [backlog](backlog.md). The outstanding load tests of stages 4–6 and the [final measurements on a cloud VM](backlog.md#final-measurements-on-a-cloud-vm) remain open; it is more convenient to go to the VM with the new ceiling already in place.

## Baseline before stage 7

- **The figure "1500 per second, p99 48 ms" is from stage 1 and has not been confirmed on the current code.** At that time the bank was a stub inside Payments.Api, a payment took two writing commands, and there was no limiter ([stage 1 report](load-testing.md#stepped-load)). On the stage 3 matrix (the bank emulator over HTTP, the limiter in Redis), 1500 payments per second without skew is already past the knee: p99 of the other merchants is 369–387 ms, and the thresholds were not met in any run; 1000 per second passes ([stage 3 result](load-testing.md#stage-3-result-before-and-after), [rerun of 16 Nov](load-testing.md#repeat-of-16-nov)). After stage 4 a payment also got the transition to `authorized`. So the first task of the stage is a new baseline on the current code. **On 26 Dec 2026 the thresholds at 1500 were met again,** in 3 runs out of 3: with a median p99 of 152 ms before the parallel Ledger writers ([report](load-testing.md#stage-7-the-experiment-with-a-relay-pause)) and 168 ms after them ([report](load-testing.md#stage-7-parallel-ledger-writers)). In the final series p99 is 158 ms at 1500 and 230 ms at 2000 ([report](load-testing.md#stage-7-the-final-series)).
- **What limited intake at stage 1:** the laptop's processor was 94% busy, of which PostgreSQL took 47.5%, Payments.Api 19.9% and k6 16.3%. The database connections were mostly idle: requests were waiting for the processor, not for locks ([report](load-testing.md#what-limits-payment-intake)).
- **The cost of a payment in the payments database** ([`PaymentStore`](../src/Payments.Api/Payments/PaymentStore.cs)) was three writing commands per approved payment, each with its own commit: the insert (`payments` and `pending_payments`), the transition to `authorized`, and the transition to `captured` (an update, a delete from `pending_payments`, an outbox row). Plus a share of a relay batch: reading and deleting from the outbox. Each command is one SQL command without an open transaction; this project rule is kept.
- **The journal was already written in batches** ([`LedgerWriter`](../src/Ledger.Service/Ledger/LedgerWriter.cs), experiment 5): one command per batch of up to 500 payments. But a Ledger instance wrote its partitions in one loop, in turn, and a lagging partition held up the others ([stage 3, step 7](load-testing.md#step-7-a-hot-partition-and-one-writer), backlog, item 8). When a partition is revoked, the unwritten batch was dropped (item 4).
- **Tools:** the [load/Matrix](../load/Matrix/README.md) matrix (`--fresh`, round-robin runs, `/invariants`, outbox and lag once a second), the steps of [load/ladder.ps1](../load/ladder.ps1), and `pg_stat_user_tables` for HOT updates (experiment 1).

## Design decisions

The decisions change guarantees or scope, so Roman makes them. The recommendations are as of the time the plan was written.

**Decision 1. How to reduce the number of commits per payment in Payments.Api.**
- (a) **A batched insert of payments**: requests within a window of up to 1–2 ms, or up to N of them, are gathered into one command `INSERT ... SELECT FROM unnest(...) ON CONFLICT DO NOTHING RETURNING`, and each request waits for its own result. One command and one commit per batch; the rule "a storage method is one SQL command" is kept. The cost: the window is added to the latency, and a command error affects the whole batch.
- (b) **A batch for status transitions too** (`authorized`, `captured`). Backlog item 6 warns: if the status of a batch is changed in one transaction, the updates may stop being HOT. To be checked with a query to `pg_stat_user_tables`.

Recommendation: (a); (b) only if, after (a), a measurement shows that the bottleneck is the status updates.

Npgsql Multiplexing was considered and rejected on 21 Dec 2026: in Npgsql 11 (the version in `Directory.Packages.props` is 11.0.0) the mode has been removed, and the `Multiplexing` setting has to be taken out of the connection string ([Npgsql 11 release notes](https://www.npgsql.org/doc/release-notes/11.0.html)). An experiment with the pool size is not run in its place: the pool was already studied in experiments 3 and 4, and there are no new grounds.

**Decision 2. `synchronous_commit = off` for the transition to `authorized`.** Only recovery needs this transition: if it is lost when the database crashes, the payment stays in `created`, and recovery asks the bank for the decision (`FindDecisionAsync`) instead of authorizing again. The transition to `captured` goes with an ordinary commit and writes WAL in order, so a `captured` cannot survive a crash without the `authorized` before it. The payment insert and the final statuses keep a synchronous commit: idempotency and the outbox rest on them. The cost visible from outside: a client that got 202 after an antifraud timeout and saw the status `authorized` through `GET /payments/{id}` may see `created` after a database crash.
- Recommendation: do it as an experiment with a measurement and record it in decisions.md only if a gain is visible. On a machine limited by the processor rather than the disk there may be none, and that is a result too.

**Decision 3. Parallel writing of partitions in the Ledger.**
- (a) A separate writing task for each partition of the instance, a shared consumer, and `Pause`/`Resume` for a partition whose writer cannot keep up (item 8). Offsets are committed after the batch is written, as now.
- (b) More Ledger instances without changing the code. This already exists, but on a laptop they share the processor and do not protect the other partitions within the same instance.

Recommendation: (a). Together with it, finishing the batch before a partition is revoked (item 4): with parallel writers a revocation has to wait for its writer anyway.

**Decision 4. Where to measure.** Matrix running natively, with the k3d cluster stopped (`k3d cluster stop highload`): on 16 Nov, without k3d, the same code at 1000 per second showed a p99 almost twice as good. k3d is only for the final check that the rollout has not broken. Recommendation: do so.

## How it will work

```mermaid
flowchart LR
    C["k6"] --> P["Payments.Api"]
   P -->|"1–2 ms window: one insert per batch"| PG[("payments DB")]
    PG -->|"OutboxRelay"| K{{"Kafka"}}
   K --> L["Ledger: a writer per partition, Pause/Resume"]
    L --> LG[("ledger DB")]
```

## Tasks

1. **Extending Matrix.** Steps without skew at a given rate (`--rate` currently exists only for scenario 3), the actual RPS, the processor time per successful payment by process (PostgreSQL, Payments.Api, the Ledger, k6), separately for the outcomes `captured`, `declined`, `voided` with their shares, and the share of dropped iterations in the report. The series report includes the test setup configuration and the warm-up.
2. **A baseline on the current code.** The matrix with `--fresh`, runs 1 and 4 (1000 and 1500 per second without skew), three runs each; steps without skew 1000 → 2000 in increments of 250. Recorded: processor time per successful payment (defined in the criteria), the actual RPS, dropped iterations, the configuration and the warm-up. `pg_stat_statements` (if the extension is not enabled, `shared_preload_libraries` and a PostgreSQL restart are needed): the number of commands and commits per accepted payment.
   **Done on 23 Dec 2026.** The baseline is 750: 3 of 3 runs, p99 127 ms; at 1000 the thresholds were never met. The goal of the stage is 1000, 3 out of 3. `pg_stat_statements` was not enabled: it requires a PostgreSQL restart, and Matrix counts commits through `pg_stat_database`.
   **2a. The experiment with `No Reset On Close=true`** (added on 23 Dec 2026, Roman's decision). The baseline showed 6 commits per payment with three writing commands: the other half comes from `DISCARD ALL`, which Npgsql sends when a connection is taken from the pool again. The experiment goes before the batched insert so as not to mix two gains: two series in a row, `--rates 750,1000`, with and without the connection reset (`--reset-on-close on` and `off`). What is compared is the PostgreSQL processor time and the commits per payment at the same rate, the p99 at 750, and whether 1000 passes.
   **What the setting changes.** The session state survives the return of a connection to the pool. One place depended on the reset: `AdvisoryLeaderLock.DisposeAsync` did not release the lock itself but returned the connection to the pool. This did not get in the way of the experiment: the lock is taken once in the life of the process. Now it is released explicitly, both on shutdown and on a failed acquisition; integration tests check this. The rest was checked on PostgreSQL: an unclosed transaction is rolled back, `SET LOCAL` does not leak, and the index build (`DatabaseSchema.CreateIndexConcurrentlyAsync`) cleans the session itself. Following a reviewer's remark on 24 Dec 2026, the cleanup was fixed in both places: previously, on an error or a cancellation, the lock could remain on a session in the pool, even with the connection reset. Now a session that could not be cleaned is closed.
   **Result of 24 Dec 2026** ([report](load-testing.md#stage-7-the-experiment-with-no-reset-on-close)): PostgreSQL CPU time per payment is 9–11% lower, there are 3 commits per payment instead of 6, and p99 at 750 is 114 ms against 128. 1000 passed in 2 runs out of 3, and without the setting in none. The setting is on permanently (Roman's decision, 24 Dec 2026). A repeated series on this code confirmed the saving, but 1000 again passed 2 times out of 3 ([reference point](load-testing.md#stage-7-the-reference-point-for-batched-inserts)). So the target of 1000 was not met yet; next comes the batched insert. Its measurement is two series in a row, with the insert off and on.
3. **The batched insert** (decision 1a). An aggregator of requests in Payments.Api: the window and the batch size are settings checked at startup; a bounded queue with backpressure and defined behavior on overflow (a fast rejection, not memory growth); a request canceled by the client before the batch is sent does not get into the batch; metrics of the batch size, the wait in the window and overflows.
   **Risk: an unknown result of a batch commit.** If the response to a command is lost, a retry is safe for the database (`ON CONFLICT DO NOTHING`), but the handler has to tell its own row from a row of another request. Before this task, on a conflict, `ReplayAsync` answered 202 and did not start the saga; after 30 seconds recovery (`PaymentSaga.ContinueAsync`) asked the bank for the decision, got 404 and moved the payment to `declined` (since 24 Dec 2026, `voided`): no money moved, but a normal payment was lost for the client. This was possible with a lost response to a single insert too; with a micro-batch it affects many payments at once. The rule: after a retry, find the row by key; if its `id` matches the one created in this handler (`Guid.CreateVersion7()` on the server; a client's retry always comes with a different one), the row is its own, and the handler continues the saga; if it does not match, the request goes through `ReplayAsync`. The rule is checked by tests rather than assumed proven.
   **Risk: a race between the handler and recovery.** A matching UUID does not protect against recovery that has already picked up the payment. Before the timeout reversal described below, if the handler hung for longer than `StaleAfter`, recovery asked the bank, got 404 and moved the payment to `declined`, and then the handler authorized it at the bank: a hold was placed, and `MarkAuthorizedAsync` did not work because the status was final. The payment was `declined`, and the buyer's money was on hold. The transitions `WHERE status = ...` protect the row but not the bank call.
   The criterion (mandatory): the handler and recovery do not make incompatible decisions on one payment. A time budget and a lease in PostgreSQL do not ensure this: neither of them cancels an HTTP request already sent to the bank. A 404 response with an unknown authorization outcome is not final until there is a protocol with the bank.
   **The mechanism is a timeout reversal: first the decision in the database, then a void at the bank.** The point of agreement on our side is the status transition in PostgreSQL, and on the bank's side it is `paymentId`.
   1. For `created` with a 404 response from the bank, recovery moves the payment `created → voided` with one command, as it used to move it to `declined` (`WHERE status = 'created'`, a `PaymentFinalized` event in the outbox). The `pending_payments` row is not deleted at this point but gets a mark "the bank is owed a void" (a new field of the queue). The status change, the obligation to send a void and the outbox event are written with **one SQL command**, in the same way as `MarkVoidedAsync` (instead of `DELETE FROM pending_payments`, `UPDATE pending_payments SET bank_void_owed = true`): a crash cannot leave a `voided` without the obligation to release the hold.
   2. If the transition went through, the handler can no longer do `MarkAuthorizedAsync`: both transitions expect `created`, and one wins. Recovery sends the void to the bank and acts on the response (`VoidOutcome`):
      - `Voided`: there is no hold, the obligation is fulfilled, and the row is deleted;
      - `Conflict` (409, the bank declined the late authorization): the row is deleted only because the bank's contract makes a decline final: there is no hold, and a later authorization of the same `paymentId` cannot be approved. In the emulator this is written explicitly: "The same payment id always gets the same decision; the only change it can see later is a void of an approved payment" (`src/bank-emulator/bank.go`). This requirement for the bank is recorded in decisions.md and fixed by an emulator test;
      - `NotFound`: after the emulator is extended, for a void with an unknown `paymentId` it records the cancellation and answers `Voided`. After a restart it has lost its records, but it accepts a new void in the same way. So `NotFound` means a breach of contract (an old version of the emulator, a wrong address), not a restart: the obligation is kept, with retries at growing delays and manual review after the fifth failure, as for `Unknown`;
      - `Unknown` (a timeout, 5xx, an open breaker): a retry with the existing delays of 30, 60, 120, 240 s; after the fifth error the row goes to manual review (`manual_review`, the alert `PaymentsRecoveryManualReview`) and does not stay in the queue forever. A crash between the transition and the bank call loses nothing: the obligation is stored in the same row.
   3. If the transition did not go through, the payment is already `authorized` by the handler: no void is sent, and recovery follows the ordinary path for `authorized`.

   The bank emulator remembers a cancellation by `paymentId` even if there has been no authorization yet (before this change `Void` for an unknown `paymentId` answered `ErrNotFound` and remembered nothing, `src/bank-emulator/bank.go`). Cancellations, like all of the emulator's decisions, are kept in memory and disappear when it restarts. Without durable storage of decisions and cancellations at the bank, the guarantee "no hold after a reversal" does not hold across a bank restart: an authorization that arrives after the restart may place a new hold. Durable storage is not added to the emulator; the limitation is recorded in limitations.md together with a requirement for a real bank to store a cancellation by `paymentId` durably and for longer than the window in which a late authorization may arrive. The bank orders requests for one `paymentId`: a late authorization after a cancellation gets `voided`, and an authorization that came before the void loses its hold on the void. A handler whose authorization was late gets `voided` or cannot move to `authorized`, and goes to `MovedOnAsync`. What changes is the emulator (recording the cancellation), the `pending_payments` schema, the recovery branch for `voided` with a pending void, and the tests.
   The cost: such payments become `voided` instead of `declined`; the emulator's contract changes; the `payment.voided` event goes to the merchant before the bank has confirmed releasing the hold. A reversal also cancels a normal, merely slow payment if its authorization reached the bank later than `StaleAfter` (30 s); with bank timeouts of 300 ms per attempt and 2 s in total this is an extreme case (a pause of the process or the network). This cost is accepted explicitly and recorded in decisions.md, along with the fact that not every real acquirer supports a void of an unknown authorization. The handler's time budget (less than `StaleAfter`, checked at startup) remains an optimization, not a protection: it reduces the number of reversals. This also closes the item in [limitations.md](limitations.md) about declining a payment without the bank's decision.
   Tests: a successful commit with a lost response; a retry with the same UUID and fingerprint; a different UUID with the same key; a different request fingerprint; the bank does not get a second authorization, and recovery correctly completes an unfinished payment; a race with recovery: a lost commit response, a handler delay longer than `StaleAfter`, the handler and recovery continuing the saga at the same time (`FakeTimeProvider`). Reversal: 404, then the authorization goes through, the handler takes the payment to `captured`, then recovery; a payment cannot end up `captured` with a released hold (the transitions to `voided` and `authorized` are mutually exclusive); recovery crashes between the transition to `voided` and the bank call, and after a restart the void is sent again; a late authorization after the transition to `voided` leaves no hold; a repeated void is idempotent; a failure of the transition command leaves neither `voided`, nor an event, nor an obligation; one test for each bank response to a void (`Voided` and `Conflict` remove the obligation; `NotFound` and `Unknown` keep it and end in manual review); an emulator test step by step: an authorization is declined, a repeated authorization with the same `paymentId` is refused again, a void answers 409, the bank's decision (`GET`) is `declined` without an authorization code, and there is no hold; the same scenario through Payments.Api: the obligation is removed and the payment stays `voided`; emulator tests for recording a cancellation for an unknown `paymentId`. Plus a repeated key within one batch and between batches, an error in one row, and stopping the service with a non-empty window (`FakeTimeProvider`).
   **Done on 25 Dec 2026** ([report](load-testing.md#stage-7-batched-inserts)). On by default (`InsertBatching:Enabled`), a 2 ms window, up to 100 payments per batch, a queue of up to 1000, and 503 beyond it. PostgreSQL CPU time per payment is 9% lower at 750 and 12% lower at 1000, with 2.2 commits instead of 3. p50 at 750 grew by 1.3 ms and at 1000 did not grow (the allowance is 3 ms). **The target of 1000 was met in 3 runs out of 3**, p99 152–157 ms.
   Two things differ from the plan:
   - On Windows the window is timed by a high-resolution system timer: .NET timers there tick every 15.6 ms, and a 2 ms window would become 16. A separate test checks this, and it makes sense only on Windows.
   - The pending void (`bank_void_owed`) is written with an upsert, not an `UPDATE`: if for some reason there is no row in `pending_payments`, the obligation is still not lost.

   **Changes after the review on 25 Dec 2026.** They did not slow intake noticeably: the difference from the night series is 1–2%, within the spread ([the task 4 series](load-testing.md#stage-7-the-experiment-with-synchronous_commit-for-authorized)).
   - If the writer crashed, the waiting requests get an error at once. Previously they hung until the service finished stopping, 30 s.
   - A lost response to a single insert after a rejected batch is no longer an error: retrying and recognizing a row written by the first attempt now work the same way for all inserts (`PaymentInserter`).
   - On Windows, stopping does not wait for the end of the window, and without a window the system timer is not created.
   - The order of rows in a batch is set by an `ORDER BY` in the query itself: PostgreSQL does not promise the order of `unnest`.
   - A request canceled before it was queued never enters the queue.
   - The batch size is written to the metric only after success; the new metrics are rejected batches and the queue depth. The Matrix report got a column "Payments per INSERT".
   - The wait of the payments of a rejected batch is counted up to their own inserts. A batch of one payment with an error is not sent a second time.
   - With insert batching disabled, the queue is closed from the start: a direct call gets an error instead of waiting forever.

   Deliberately not done (Roman's decision): closing the window earlier when a full batch has gathered; counting live waiters in the queue separately; splitting the aggregator and the writer into two classes.
4. **The experiment with `synchronous_commit` for `authorized`** (decision 2). A "before and after" pair under load. The check of the guarantees has two parts:
   - **The consequence of a loss is modeled directly:** after `authorized` the row is returned to `created`, as if the asynchronous commit had disappeared; recovery takes the payment to its outcome without a second authorization at the bank.
   - **A crash of PostgreSQL** (`pg_ctl stop -m immediate`) on an isolated database, not on the working database of the platform's working database, serves only as a check of crash recovery. Such a stop usually keeps what has already been handed to the OS, does not reliably reproduce the loss of unflushed WAL, and may interrupt a WAL write that has not finished yet. So the absence of a loss in one experiment does not prove durability; the report records the observed result and, separately, the allowed consequences of a loss (the transition to `authorized` disappears, and a client may see `created` instead of `authorized`).

   **Done on 25 Dec 2026** ([report](load-testing.md#stage-7-the-experiment-with-synchronous_commit-for-authorized)). The setting `PaymentStore:AsyncAuthorizedCommit` exists but is off: at 1000 per second the gain cannot be told from the spread between series.
   - The transition command itself turns on the asynchronous commit: `RETURNING set_config('synchronous_commit', 'off', true)`. It is in effect until the end of its transaction, that is, for one command. A `SET` on the connection will not do: with `No Reset On Close=true` it would pass to the insert and the final statuses.
   - WAL writes per payment are 28–29% fewer, and PostgreSQL processor time is 2% lower. The condition proposed before the series (less processor time or a lower p50 at 1000, ranges that do not overlap, p99 no worse) is formally met, but the night series without the setting showed the same numbers as the series with it.
   - At 1250 p50 is 11% lower, but the step was not taken either with the setting or without it.
   - The loss was checked by crashing a real PostgreSQL instance (`AuthorizedCommitTests`): only `authorized` disappears, and recovery captures the payment without authorizing it again.
   - The setting does not change the number of commits, so a column "WAL writes per payment" was added to the Matrix report.
5. **Status transitions in batches** (decision 1b), only if tasks 3 and 4 confirm that the bottleneck is the status updates. HOT: the difference of the `pg_stat_user_tables` counters (`n_tup_upd`, `n_tup_hot_upd`) before and after a series, not the absolute values; take into account all updates of the table during the series and the size of the indexes.

   **Why it was taken up.** After task 3 a payment has 2.2 commits, and two of them are status transitions. At 1000 per second PostgreSQL spends 2.7 ms of processor time per payment, more than any other process of the test setup. A prototype in the cloud (PostgreSQL 16, 1000 payments per second, batches of three on average) showed 0.51 ms instead of 0.84 for both transitions. That is a different machine and only the transitions, without the rest of the test setup, so the number is a reason for an experiment, not the expected gain.

   **The whole test setup in the cloud showed no gain** (25 Dec 2026, 40 s each): a batch had 1.2 payments on average at 600 per second and 1.5 at 1000. Commits at 1000 became 1.87 instead of 2.49, but the PostgreSQL processor time did not change: 0.91 ms against 0.92. The database there answers faster than payments arrive, and batches have nothing to grow from. The saving on commits apparently went into the command itself: for a batch it is more complex than for a single payment. On the laptop at 1000 per second the database is slower: one `INSERT` there holds 6–7 payments, although the window gives about three. So only the series on the laptop decide.

   **Enabled on 25 Dec 2026** (`TransitionBatching:Enabled`, Roman's decision, [report](load-testing.md#stage-7-writing-transitions-in-batches)). All the conditions written down before the series were met. At 1000 per second:
   - PostgreSQL and Payments.Api spend 3.35 ms of processor time per payment instead of 4.04, with 0.97 commits instead of 2.15;
   - p50 is 84 ms instead of 101, p99 is 112 instead of 206;
   - HOT updates are 97.3% instead of 96.5.

   Step 1250 passed 3 times out of 3, and without batches not once. The whole laptop spends almost the same per payment, 7.25 ms instead of 7.36: most of the saving was taken by Docker, where Kafka and Redis run.

   What was decided in the code:
   - There are two batches with their own writers: `authorized` and `captured`. `declined`, `voided` and reversals are written one by one: there are few of them.
   - There is no window: a batch takes whatever accumulated while the previous one was being written. A payment has two transitions, and a window would be added to the latency twice.
   - A batch skips a row that another transaction holds (`FOR NO KEY UPDATE SKIP LOCKED`). The saga itself writes its transition with its own command, which waits and gives the final answer. One busy payment does not hold up the others, and two batches do not wait for each other.
   - Recovery writes one by one, as before.
   - If the response to a batch is lost, the command is repeated once. A payment that is already in the required status after that is considered written, and the request goes on instead of waiting 30 s for recovery.
   - The queue has no limit: it holds no more entries than there are requests in progress. Rejecting a payment here is impossible anyway, since the bank already holds the money.

   **The cost.** Each transition has one writer. If the connection to the database stops responding without being closed, the transitions of all payments of the instance wait for the command timeout, 30 s, not just one payment. The batched insert has the same property.

   **The condition for turning it on, written down before the series.** Two series, one after the other on the same evening:

   ```powershell
   docker stop payments-mongo
   dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --transition-batching off
   dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250 --repeats 3 --transition-batching on
   docker start payments-mongo
   ```

   Both series take the other settings from `appsettings.json`: the batched insert and `No Reset On Close` are on, and the transition to `authorized` waits for the write to disk. The series differ only in how transitions are written. `--fresh` clears the databases and topics before each one: otherwise the second would run on tables filled by the first.

   Turn it on if at 1000 per second all of this holds:
   - PostgreSQL and Payments.Api together spend at least 0.3 ms less per payment, and the ranges of the three runs do not overlap. The spread of PostgreSQL between past series with the same settings is about 0.05 ms (2.69–2.74), so this spread alone is not enough for 0.3 ms;
   - p50 grew by no more than 5 ms, and p99 is no more than 30% above the series without the setting and below 500 ms. Two series of 25 Dec 2026 with the same settings differed by 3.5 ms and by 17%;
   - the share of HOT updates (a Matrix column, the median of the runs) is no more than 1 percentage point below the series without the setting. An absolute threshold will not do here: on the laptop, even without transition batches, the medians of three series of 25 Dec 2026 are 96.8–97.3%, with a spread of 0.5 points between them. The size of the indexes is not recorded separately: a HOT update does not touch indexes;
   - `/invariants` is `ok: true` in all runs.

   At 1250 we look at whether the step passes in three of three runs: this is the new knee, but it is not a condition for turning the setting on.

   **5a. The experiment with a relay pause** (added on 26 Dec 2026, Roman's decision).

   **Carried out on 26 Dec 2026, the pause was not turned on** ([report](load-testing.md#stage-7-the-experiment-with-a-relay-pause)). Neither of the two gains written in the condition was obtained:
   - at 1250 the whole platform spends 5.54 ms per payment instead of 5.69: 0.15 less, with a threshold of 0.3;
   - Without the pause, 1500 also passes in 3 runs out of 3. This is the desired goal of the stage.

   The assumption about the cause was not confirmed. Even without the pause the relay sent about 44 payments per pass, not 11. With the pause there were half as many passes, but Docker spends only 10% less. The cost is within the allowance: a payment reaches the journal 18 ms later.

   Below is the experiment as it was conceived.

   **Why.** Writing transitions in batches freed processor time of PostgreSQL and Payments.Api, but the total CPU time per payment did not fall. At 1250 per second all processes of the test setup together spend 5.69 ms on it, and without batches they spent 5.68–5.74. The difference was taken by Docker, where Kafka runs: 1.84 ms instead of 1.20–1.25.

   The likely cause is the relay. It sends to Kafka everything that has accumulated in the outbox and goes for the next batch right away. The faster the database, the smaller the batches and the more requests to Kafka. Judging by the number of commits, the relay makes about five times as many passes. This is an estimate: Matrix does not count the passes themselves.

   **What we check.** The service already has the setting `Outbox:BusyDelayMs`: that is how many milliseconds the relay waits after each batch it has sent. It is 0 now, and 20 in the experiment. The Windows timer ticks every 15.6 ms, so a relay loop will take about 31 ms: roughly 32 batches per second of 39 payments instead of 110 of 11.

   **The cost.** A payment reaches the journal later, by 15 ms on average and 31 at most. The pause does not delay the response to the client, which does not wait for the relay. The relay will work through the backlog after a Kafka failure more slowly, up to 500 payments per loop, that is about 10,000 per second.

   **A short check in the cloud** (26 Dec 2026, Linux, 1000 per second, one 40 s run each): Kafka spends 0.12 ms of processor time per payment instead of 0.28, and the other processes of the test setup spend the same. Journal delay: p50 104 ms instead of 99, p99 477 instead of 401. One run is not enough for a conclusion; the series on the laptop decide.

   For the experiment, the `--relay-pause` parameter and the columns "Docker", "Whole test setup" and "Journal delay" were added to Matrix.

   **The condition for turning it on, written down before the series.** Two series, one after the other:

   ```powershell
   docker stop payments-mongo
   dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3 --relay-pause 0
   dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3 --relay-pause 20
   docker start payments-mongo
   ```

   Turn it on if there is at least one gain out of two:
   - at 1250 the whole platform spends at least 0.3 ms less per payment (medians), and the ranges of the three runs do not overlap. In four series of 25 Dec 2026 this number was 5.68–5.74 ms, and within one series the runs differed by 0.22;
   - 1500 passes 3 times out of 3 with the pause, and no more than once without it.

   And the cost is no higher than allowed:
   - at 1250 the response p50 grew by no more than 5 ms, and p99 by no more than 30% and stays below 500 ms;
   - the p99 of the journal delay at 1250 (the median of the runs) exceeds the worst run without the pause by no more than 50 ms. The pause itself gives up to 31;
   - `/invariants` is `ok: true` in all runs.

   The processor time of PostgreSQL and Payments.Api alone is not a condition: in task 5 it dropped by 17%, while the whole test setup spent the same.

   If the pause pays off, in the service it will remain only after an incomplete batch. Then the relay will work through what accumulated during a Kafka failure without pauses.
6. **Parallel Ledger writers** (decision 3a, backlog item 8). A writing task per partition, `Pause`/`Resume`, and offsets committed strictly after the batch is written and in order within a partition. A memory limit: the number of unwritten messages per partition and per instance is bounded, and when the limit is reached the partition is paused. An ownership number for each assignment of a partition: a writer commits an offset only if its number is current; otherwise a late writer, after the partition was revoked and assigned again to the same instance, would commit its own offset over the new owner's (the commit would go through, since the group member is the same) and move it back. Tests: a slow partition does not hold up its neighbors, the order within a partition is kept, a failed offset commit leads to redelivery, and `processed_payments` filters it out; a revocation, a repeated assignment and a late finish of the old writer.

   **Done on 26 Dec 2026** ([report](load-testing.md#stage-7-parallel-ledger-writers)). The other partitions lag by 7 messages instead of 1399, and the slow one is written 2.7 times faster. At 1250 per second a payment reaches the journal in 80 ms instead of 152, and the total CPU time per payment is 5.51 ms instead of 5.69. At 1500, 3 runs out of 3 passed. At 1250 the thresholds were met in all three runs, but only two of them are valid: in the third, unrelated processes took slightly more than the allowed 0.7 of a logical processor (0.70 after rounding). So the condition below, three valid runs at each rate, was met with an exception at 1250: we accepted the two valid runs and went on to task 7.

   What was decided in the code:
   - There is still one consumer and one read loop per instance, while each partition has its own writer ([`PartitionWriter`](../src/Ledger.Service/Consuming/PartitionWriter.cs)). The loop hands messages out to the writers and does not wait for the database. It works in its own thread, not in a pool thread.
   - There are at most 10,000 unwritten messages in memory per partition and 40,000 per instance. The partitions share the second limit equally: with eight, 5000 each, so a lagging one cannot take the share of the others. At the limit a partition is paused, and reading resumes when the writer has worked through half.
   - Only the read loop commits offsets: one request for all partitions, no more often than once every 50 ms. It takes them from the writers that hold the partitions now. The writer of a revoked partition finishes the command it has started, but it has nobody to hand its offset to (since task 7 the revocation waits for it and commits on its behalf). This is stricter than the rule in the plan: the ownership number does not have to be checked before a commit, and it remains only for the logs.
   - A failed batch is repeated once a second before the next one and holds up only its own partition.

   What was found along the way:
   - **The Kafka client's background commit did not fit** (`EnableAutoCommit` together with `StoreOffset`). Kafka disappeared for 15 seconds, and in one run out of eight the consumer did not return to the group: the return was waiting for responses to 178 commits already sent. Now there is always only one commit in flight.
   - **The client remembers a pause even after a rebalance.** A partition that was revoked while paused and then returned would not be read. So the pause is lifted on revocation.
   - **With the client's default settings** a partition stood still for up to a second after a pause, and the backlog took seven times longer to clear. Other settings were chosen; they are in `PaymentsConsumer`.

   What was fixed on 26 Dec 2026 following the reviewer's remarks:
   - The writer of a revoked partition gives up its queue at once and holds only the batch it is writing. Previously it held everything it had read until the command finished. With a blocked journal and six rebalances in a row, memory grew to 240 MB; now it grows to 182 MB.
   - Before each command a writer checks whether it has been stopped. It does not check ownership: that number is needed only for the logs. The window is not closed completely: a revocation may come right after the check. This is harmless, since `processed_payments` filters out the duplicate.
   - Two limitations were recorded: a late write may break the order of postings, and waiting for a commit has no limit of its own ([limitations](limitations.md)).

   What was fixed on 26 Dec 2026 after the second review:
   - The cancellation source is disposed by the writer itself when it has finished, not by `Stop()`. Otherwise a wait started at the same moment might not learn about the cancellation: in a separate experiment this happened 47 times in 13 million attempts. Such a writer would never finish, and stopping the service would wait for it up to the host's limit. On the writer itself it did not happen in 10 million stops.
   - The ends of paused partitions are queried by a separate `AdminClient`. Previously the metric called the consumer from another thread, which its documentation does not promise to support, and an unexpected error in this query stopped the reading. Now it is only written to the log.
   - `Consumer:MaxUnwritten` is at least 8, the number of partitions of the topic, otherwise the service does not start. Previously a limit of 1 message actually meant 8.
   - When there is nothing to commit, the loop waits for the next interval instead of checking the writers after every message. The cost: the first commit after an idle period may come 50 ms later.
   - Tests were added: the shared limit of the instance, a metric error, a revocation and a stop during a query for a partition's end, a repeated `Stop()`.

   **The acceptance condition, written down before the series.** First the hot partition, on the code before task 6 (`81972b4`, a separate working copy) and on the new code, on the same evening. This is the scenario of step 7 of stage 3 at 1500 per second: the Ledger writes payments one by one, and 90% come to one merchant without its own quota, so its whole flow goes to one partition. Then an ordinary load on the new code:

   ```powershell
   docker stop payments-mongo
   git worktree add ..\Highload-before 81972b4
   cd ..\Highload-before
   dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
   cd ..\Highload
   Copy-Item ..\Highload-before\load\reports\* load\reports -Recurse
   git worktree remove ..\Highload-before
   dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
   dotnet run --project load\Matrix -c Release -- --fresh --rates 1250,1500 --repeats 3
   docker start payments-mongo
   ```

   The hot partition, the new code against the old. The responses to clients are not a condition here; the scenario checks the journal:
   - "Lag of the other partitions, max." is no more than 100 messages and at least 5 times smaller than before the task. At stage 3 it reached 850, and in the cloud it became 5 instead of 531 (preliminary, one run);
   - the hot partition is written no more slowly;
   - `/invariants` — `ok: true`.

   The ordinary load, 1250 and 1500, against the series `matrix-20261226-005923` (26 Dec 2026, commit `b6be68a`, also without a relay pause):
   - both rates pass in 3 runs out of 3;
   - the lag of all partitions does not grow in the second half of the run, and after the load the journal catches up in no more than 5 seconds;
   - the total CPU time per payment is no more than 5.99 ms at 1250 and 5.03 at 1500 (medians). This is 0.3 ms more than in that series: the same amount was used as the threshold in task 5a;
   - the journal delay at 1250: p50 is no more than 162 ms (it was 152), and p99 no more than 376 (the worst run was 326);
   - `/invariants` is `ok: true` in all runs.

   If the condition is not met, task 7 waits until the cause is found.
7. **Finishing the batch on partition revocation** (item 4). A revocation waits for the partition's writer with a time limit, and when the limit expires it interrupts the command (added on 26 Dec 2026: with a blocked database and frequent rebalances the old and new writers took all 16 connections); after losing ownership a writer does not commit the offset; stopping the service with an unfinished write. A rebalance test.

   **Done on 26 Dec 2026** ([report](load-testing.md#stage-7-finishing-a-batch-when-a-partition-is-revoked), a check in the cloud: the numbers are preliminary, and on the laptop only the tests check this task).
   - A revocation stops the writers: they do not start new commands, and a command already started has 2 s (`Consumer:RevokeWaitMs`, from 0 to 10,000). What was finished is committed before the partition leaves. After 2 s the consumer requests cancellation of the command, and whatever was not written in time is written by the next owner. If the command did make it, the next owner skips its payments through `processed_payments`.
   - After the cancellation request the revocation waits for the writer up to 3 more seconds. A healthy database cancels a command in hundredths of a second, so as a rule the previous owner has already finished by the time the new one starts. If the database does not respond, Npgsql waits for the cancellation longer, up to 30 s, and the old writer keeps its connection for that time, but the revocation waits for the writers for no more than 5 s ([limitations](limitations.md)). The offset commit comes after that and waits for Kafka for as long as it takes to respond. So the limit is not derived from the connection string.
   - Stopping the service follows the same path. Previously it cut the commands off at once, and after every deployment the last batches were read again.
   - If Kafka took the partitions away itself, the offsets are not committed and nobody waits, neither at once nor at the next rebalance: the new owner may have started already. The commands are interrupted after the same 2 s.
   - A late writer still cannot hand over its offset: only the read loop takes it, and only from the current writers.
8. **An end-to-end trace through Kafka** (item 1). `traceparent` in the outbox row and in the message header, and a batch span in the Ledger with links to the traces of the payments. Tests: the context passes through the outbox and Kafka, a repeated relay publication carries the same context, the batch span links to all payments of the batch. It is needed to see, at the new ceiling, where the time from the request to the journal goes.

   **Done on 28 Dec 2026** ([report](load-testing.md#stage-7-an-end-to-end-trace-through-kafka), a check in the cloud; [the cost on the laptop](load-testing.md#the-cost-of-the-trace-through-kafka)).
   - The outbox row stores the payment's `traceparent`, the relay puts it in the message header, and the Ledger writes the batch in the span `ledger batch`, with links to all the sampled traces of the batch. The span `outbox publish` links to them in the same way.
   - The batch span also continues the trace of the first such payment. Links alone are not enough: the sampler decides by the parent, and with 1% sampling a span without one would be missing 99 times out of 100.
   - The trace of a payment that was not sampled is not passed on: there would be nothing to look at.
   - A repeated publication carries the same context: it comes from the outbox row, not from the relay's span.
   - The setting is `PaymentStore:TraceEvents`, on by default. For the pair "on and off" Matrix has `--kafka-trace on|off`.
9. **The final series and closing.** The matrix on the final commit with the same set as in task 2, on the same data and settings; failed runs stay in the report with the reason; at 1250 per second three valid runs are required, and an invalid one is repeated (in task 6 only two were valid); the overhead of tracing is assessed by a separate pair (the trace through Kafka on and off). The report in load-testing.md with "before" and "after" numbers, dates, commits and commands; rows in decisions.md; limitations.md (without durable storage of decisions and cancellations at the bank, the reversal guarantee does not hold across its restart, and the emulator's cancellations live until it restarts; the item about declining without the bank's decision is closed); README ("Stages", the main result); backlog items 1, 4, 6 and 8 are closed or rewritten.

   **Done on 30 Dec 2026** ([report](load-testing.md#stage-7-the-final-series)). All the conditions recorded before the series are met, and all 40 runs are valid.
   - The rates from 500 to 2000 met the thresholds in 3 runs out of 3. There is little headroom at 2000: p95 is up to 190 ms against a threshold of 200.
   - The trace through Kafka costs 0.01 ms of CPU time per payment against a limit of 0.3 and stays on.
   - If the antifraud check rejects every payment, 1000 per second passes in only one run out of three. This does not affect the criteria of the stage: they are set for the usual mix.
   - Backlog items 4, 6 and 8 are closed. Item 1 still has the link from the trace to the original request in recovery.

## Order of work

Strictly in order: extending Matrix → the baseline → the experiment with `No Reset On Close` → the batched insert → `synchronous_commit` → status transitions in batches (only if the bottleneck is confirmed) → the experiment with a relay pause → parallel Ledger writers → partition revocation → the trace through Kafka → the final series. Each task is its own commit; code and documents go in separate commits.

## Completion criteria (laptop)

By the [laptop rule](backlog.md#the-laptop-rule-for-load-tasks): Release, 1% trace sampling, the open model, three runs, medians, `dropped_iterations` ≤ 1%, `/invariants` is `ok: true` after every run, k3d stopped.

- **The knee has moved.** The last step without skew that counts is above the baseline from task 2 by at least one step (250 per second), and the matrix thresholds are met in 3 of 3 runs. The goal "1500 per second without skew passes" is desired, not mandatory: how much the laptop can give is unknown before task 2. Reached on 26 Dec 2026 ([report](load-testing.md#stage-7-the-experiment-with-a-relay-pause)). **Final result: 2000 instead of 750.**
- **Less CPU time per finalized payment.** The CPU time of PostgreSQL and Payments.Api and the number of commits per finalized payment are below the baseline. Finalized means having reached `captured`, `declined` or `voided` in the payments database; an HTTP 202 response alone does not count. The CPU time is recorded over equal intervals; the background consumption is recorded separately before the load and subtracted. The numbers are shown separately for the outcomes `captured`, `declined` and `voided` together with the shares of the outcomes: `captured` is more expensive (an extra transition, an outbox row, a write to the journal), and a shift in the shares would distort the average. This number depends less on noise from other processes than p99.
- **Latency and errors are no worse.** At every rate compared, all at once: p99 < 500 ms (the threshold of `load/payments.js`), p99 growth of no more than 20% over the baseline at the same load, errors < 1%, `dropped_iterations` ≤ 1%. At 1000 per second the median p50 grew by no more than the batch window plus 1 ms.
- **The journal keeps up at the new ceiling.** At the last step that counts, the lag of all partitions does not grow in the second half of the run, and after the load the journal catches up in no more than 5 seconds; a slow partition does not hold up its neighbors in the instance (the same scenario as in step 7 of stage 3).
- **The guarantees are in place.** The end-to-end tests of idempotency, the outbox and recovery pass; the reconciliation of the Ledger with the payments after the series matches.

The thresholds are initial: after task 2 they may be revised, with the reason recorded. **All the criteria were met on 30 Dec 2026** ([the final series](load-testing.md#stage-7-the-final-series)); the thresholds did not have to change.

## Risks

- **The noise of the test setup is greater than the gain.** On 16 Nov the background load changed p99 more than the steps of stage 3 did. The protection: alternating runs, medians, the "processor time per payment" number and identical conditions of the series.
- **k6 on the same machine** takes about a sixth of the processor; the generator will eat part of the gain.
- **Docker Desktop and the Kafka port.** At stage 1, at 94% of the processor, the relay starved because of the priority of `com.docker.backend`; the matrix checks the priority, but above 1500 per second the asynchronous part may again hit it rather than the Ledger.
- **Little disk space.** Free some before the series: `--fresh` and large tables need space.

## Not included in the stage

- The antifraud service in the payment path under load: the matrix uses a stub, as at stage 3. The load with the real antifraud is [task 13](backlog.md#13-load-criteria-and-antifraud-diagnostics).
- Sharding the payments database and several PostgreSQL instances.
- Absolute goals on a cloud VM.
- The k3d cluster under load ([backlog item 9](backlog.md)).
