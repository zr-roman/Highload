using Microsoft.Extensions.Options;
using Npgsql;
using OpenTelemetry;
using Payments.Api.Database;
using Payments.Api.Payments;
using Payments.Api.Telemetry;
using System.Diagnostics;

namespace Payments.Api.Recovery;

/// <summary>
/// Finishes the payments whose saga stopped. Three queues, each with its own batches, passes and pauses: the payments
/// that need a decision of the bank, those whose void the bank has not confirmed, and those that need the antifraud
/// (<see cref="RecoveryDependency"/>). An open circuit stops the queue of the lookups or of the antifraud alone. The queue
/// of the voids never stops as a whole: merchants have different circuits, so an open one puts off its own voids only.
/// </summary>
public sealed class PaymentRecovery(
    PaymentStore store,
    NpgsqlDataSource dataSource,
    IServiceScopeFactory serviceScopeFactory,
    IOptions<RecoveryOptions> options,
    TimeProvider timeProvider,
    PaymentsMetrics metrics,
    ILogger<PaymentRecovery> logger,
    LeaderDataSource? leaderDataSource = null) : BackgroundService
{
    private readonly RecoveryOptions settings = options.Value;

    // The last batch of each queue, for the other two to leave alone. A payment changes queues while its saga runs: an
    // approved one is 'authorized' during the check, a denied or a reversed one owes its void while the void is on its
    // way. Without this another queue could take it at that moment and ask the same again. The database would still let
    // only one win, but a void would be sent twice, and both failures counted as attempts.
    private readonly Dictionary<RecoveryDependency, IReadOnlySet<Guid>> lastBatches = [];

    // One queue at a time takes its batch: the query, the look at the batches of the others and the note of its own are
    // one step. Otherwise another queue could finish its batch and take the next one between the query and the look: the
    // payment it has just put off would be in the result of the query still, and no longer in lastBatches.
    private readonly SemaphoreSlim selection = new(1, 1);

    /// <summary>For tests: runs between the query for a batch and the look at the batches of the other queues.</summary>
    internal Func<RecoveryDependency, IReadOnlyList<Payment>, Task>? AfterQuery { get; set; }

    protected override Task ExecuteAsync(CancellationToken stoppingToken) => AdvisoryLeaderLock.RunAsLeaderAsync(
        leaderDataSource?.Value ?? dataSource, AdvisoryLockKeys.PaymentRecovery, "Payment Recovery", logger, RecoverAsLeaderAsync, stoppingToken, metrics.Recovery);

    // The token is cancelled when the service stops and when it is no longer the leader. A payment whose saga is cut short
    // stays in the queue as it was, for the next leader.
    private async Task RecoverAsLeaderAsync(CancellationToken cancellationToken)
    {
        lastBatches.Clear();
        try
        {
            await Task.WhenAll(
                RecoverQueueAsync(RecoveryDependency.Bank, cancellationToken),
                RecoverQueueAsync(RecoveryDependency.BankVoid, cancellationToken),
                RecoverQueueAsync(RecoveryDependency.Antifraud, cancellationToken));
        }
        finally
        {
            // Only the leader reports. The last values of a former one would keep growing next to those of the new one,
            // and the alerts take the maximum.
            metrics.InProgressOldest(null, null, null);
            metrics.RecoveryManualReview(0);
        }
    }

    private async Task RecoverQueueAsync(RecoveryDependency queue, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var (batch, isFull) = await FindStaleBatchAsync(queue, stoppingToken);
                var pass = await RecoverBatchAsync(queue, batch, stoppingToken);
                await ReportOldestInProgressAsync(stoppingToken);

                if (pass.Unavailable)
                {
                    PaymentRecoveryLog.Paused(logger, queue, settings.Interval);
                    await Task.Delay(settings.Interval, timeProvider, stoppingToken);
                    continue;
                }

                metrics.Recovery.Completed((int)queue);
                if (!isFull || !pass.MadeProgress)
                {
                    // Take the next batch at once only if this one was full and moved something:
                    // a full batch of payments that fail every time would otherwise spin with no pause.
                    await Task.Delay(settings.Interval, timeProvider, stoppingToken);
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                PaymentRecoveryLog.PassFailed(logger, e, queue, settings.Interval);
                await Task.Delay(settings.Interval, timeProvider, stoppingToken);
            }
        }
    }

    private async Task<(IReadOnlyList<Payment> Batch, bool IsFull)> FindStaleBatchAsync(RecoveryDependency queue, CancellationToken stoppingToken)
    {
        await selection.WaitAsync(stoppingToken);
        try
        {
            return await SelectBatchAsync(queue, stoppingToken);
        }
        finally
        {
            selection.Release();
        }
    }

    // Under the semaphore: the only place that touches lastBatches while the queues run.
    private async Task<(IReadOnlyList<Payment> Batch, bool IsFull)> SelectBatchAsync(RecoveryDependency queue, CancellationToken stoppingToken)
    {
        IReadOnlyList<Payment> found;

        // The poll runs every Interval and is usually empty: without this, every poll is a separate one-span trace.
        using (SuppressInstrumentationScope.Begin())
            found = await store.FindStaleInProgressAsync(queue, settings.StaleAfter, settings.BatchSize, stoppingToken);

        if (AfterQuery is { } afterQuery)
            await afterQuery(queue, found);

        var others = lastBatches.Where(last => last.Key != queue).Select(last => last.Value).ToArray();
        List<Payment> batch = [.. found.Where(payment => !others.Any(other => other.Contains(payment.Id)))];
        lastBatches[queue] = batch.Select(payment => payment.Id).ToHashSet();

        return (batch, found.Count == settings.BatchSize);
    }

    // After the pass, so that the gauge shows what recovery left: a payment it has just finished no longer counts.
    // Every Interval at least, also while the bank or the antifraud is down: that is when payments wait longest.
    private async Task ReportOldestInProgressAsync(CancellationToken stoppingToken)
    {
        using (SuppressInstrumentationScope.Begin())
        {
            var (created, authorized, voidOwed) = await store.FindOldestInProgressAsync(stoppingToken);
            metrics.InProgressOldest(created, authorized, voidOwed);
            metrics.RecoveryManualReview(await store.CountRecoveryManualReviewAsync(stoppingToken));
        }
    }

    private async Task<RecoveryPass> RecoverBatchAsync(RecoveryDependency queue, IReadOnlyList<Payment> batch, CancellationToken stoppingToken)
    {
        var pass = new RecoveryPass();

        if (batch.Count == 0)
            return pass;

        var parallelOptions = new ParallelOptions { MaxDegreeOfParallelism = settings.MaxParallelism, CancellationToken = stoppingToken };
        // The saga and the HTTP clients it holds live for one pass, as they would for one request.
        using var scope = serviceScopeFactory.CreateScope();
        var saga = scope.ServiceProvider.GetRequiredService<PaymentSaga>();

        // One trace per non-empty pass: the calls of the sagas and the status updates become its children.
        using Activity? activity = PaymentsTelemetry.ActivitySource.StartActivity("payment recovery");
        activity?.SetTag("recovery.queue", TagOf(queue));
        activity?.SetTag("recovery.batch.size", batch.Count);

        await Parallel.ForEachAsync(batch, parallelOptions, async (payment, ct)
            => await RecoverAsync(queue, payment, saga, pass, ct));

        if (pass.Unavailable)
            activity?.SetStatus(ActivityStatusCode.Error, $"{TagOf(queue)} unavailable");

        activity?.SetTag("recovery.captured", pass.Captured);
        activity?.SetTag("recovery.declined", pass.Declined);
        activity?.SetTag("recovery.voided", pass.Voided);
        activity?.SetTag("recovery.skipped", pass.Skipped);
        activity?.SetTag("recovery.previously_resolved", pass.PreviouslyResolved);

        PaymentRecoveryLog.Summary(logger, queue,
                pass.Captured, pass.Declined, pass.Voided, pass.Skipped, pass.PreviouslyResolved);

        return pass;
    }

    private static string TagOf(RecoveryDependency queue) => queue switch
    {
        RecoveryDependency.Bank => "bank",
        RecoveryDependency.BankVoid => "bank_void",
        RecoveryDependency.Antifraud => "antifraud",
        _ => throw new ArgumentOutOfRangeException(nameof(queue), queue, null),
    };

    private async Task RecoverAsync(
        RecoveryDependency queue, Payment payment, PaymentSaga saga, RecoveryPass pass, CancellationToken cancellationToken)
    {
        // The circuit to the service of this queue is open: the rest of the batch is not sent there.
        if (Volatile.Read(ref pass.Unavailable))
        {
            Interlocked.Increment(ref pass.Skipped);
            return;
        }

        try
        {
            if (settings.DrillPaymentId is { } target && target != Guid.Empty && payment.Id == target)
                throw new InvalidOperationException($"Recovery drill: simulated failure for payment {payment.Id}");

            var result = await saga.ContinueAsync(payment, cancellationToken);

            switch (result.Step)
            {
                case SagaStep.Done:
                    pass.Count(result.Payment.Status);
                    PaymentRecoveryLog.Recovered(logger, payment.Id, result.Payment.Status, result.Reason);
                    break;

                case SagaStep.MovedOn:
                    Interlocked.Increment(ref pass.PreviouslyResolved);
                    PaymentRecoveryLog.PreviouslyResolved(logger, payment.Id);
                    break;

                case SagaStep.WaitsForBank:
                    // As with the antifraud below: the bank is down when its circuit is open. A lookup without an answer
                    // holds back this payment alone: when it stopped the pass, eight such payments at the head of the
                    // queue, one per worker, stopped recovery for everyone. Not counted as an attempt: a bank that is
                    // down for a few payments, too few to open the circuit, must not send them to manual review.
                    if (result.BankDown)
                    {
                        Volatile.Write(ref pass.Unavailable, true);
                    }
                    else
                    {
                        await store.PostponeLookupAsync(payment.Id, cancellationToken);
                        Interlocked.Increment(ref pass.Deferred);
                    }
                    Interlocked.Increment(ref pass.Skipped);
                    break;

                case SagaStep.WaitsForAntifraud:
                    // No fail open here: the payment waits in 'authorized' for a decision, its money held at the bank.
                    // A check without a decision (a timeout, a 503) holds back this payment alone: under load some
                    // checks fail while the rest get decisions, and a pause for each of them stalled the queue (stage 4
                    // drill, docs/load-testing.md). It is checked again after a pause of its own: without one, a full
                    // batch of such payments came back every time, and nothing behind it was recovered. The antifraud
                    // is down when its circuit is open: the breaker of HttpAntifraud opens on half of the checks failing.
                    if (!result.AntifraudDown)
                    {
                        await store.PostponeCheckAsync(payment.Id, cancellationToken);
                        Interlocked.Increment(ref pass.Deferred);
                    }
                    else if (queue == RecoveryDependency.Antifraud)
                    {
                        Volatile.Write(ref pass.Unavailable, true);
                    }
                    // Otherwise the bank has just approved this payment: it is 'authorized' now and waits in the queue
                    // of the antifraud, and the queue of the bank goes on.
                    Interlocked.Increment(ref pass.Skipped);
                    break;

                case SagaStep.OwesVoid:
                    // Its own pause, and the pass goes on, whichever queue it is: the void goes through the pipeline of
                    // the merchant, whose failures say nothing of the bank for the others. A refusal of the open circuit
                    // is not an attempt: the bank was not asked.
                    PaymentRecoveryLog.VoidOwed(logger, payment.Id, result.Reason);
                    if (result.BankDown)
                    {
                        await store.PostponeVoidAsync(payment.Id, cancellationToken);
                        Interlocked.Increment(ref pass.Deferred);
                        Interlocked.Increment(ref pass.Skipped);
                    }
                    else
                    {
                        await DeferAsync(payment, pass, cancellationToken);
                    }
                    break;

                default:
                    throw new InvalidOperationException($"Unexpected saga step {result.Step} for payment {payment.Id}");
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            PaymentRecoveryLog.RecoveryFailed(logger, ex, payment.Id);
            // If PostgreSQL is unavailable this update fails too: let the pass fail and retry later, without
            // misclassifying a system-wide outage as a permanent payment failure.
            await DeferAsync(payment, pass, cancellationToken);
        }
    }

    // A failure of this payment alone: it is tried again after a pause, and after the fifth one a person looks at it.
    private async Task DeferAsync(Payment payment, RecoveryPass pass, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref pass.Skipped);
        var manualReview = await store.DeferRecoveryAsync(payment.Id, cancellationToken);
        Interlocked.Increment(ref pass.Deferred);
        if (manualReview)
            PaymentRecoveryLog.ManualReview(logger, payment.Id);
    }

    /// <summary>
    /// What happened during one recovery pass. 
    /// Written concurrently by the workers of Parallel.ForEachAsync.
    /// </summary>
    private sealed class RecoveryPass
    {
        public int Captured, Declined, Voided, Skipped, PreviouslyResolved, Deferred;

        /// <summary>The circuit to the service of the queue is open. Never set in the queue of the voids.</summary>
        public bool Unavailable;

        /// <summary>
        /// At least one payment left the queue or was put off, so the next batch is not the same one.
        /// </summary>
        public bool MadeProgress => Captured + Declined + Voided + PreviouslyResolved + Deferred > 0;

        public void Count(PaymentStatus final)
        {
            switch (final)
            {
                case PaymentStatus.Captured: Interlocked.Increment(ref Captured); break;
                case PaymentStatus.Declined: Interlocked.Increment(ref Declined); break;
                case PaymentStatus.Voided: Interlocked.Increment(ref Voided); break;
                default: throw new InvalidOperationException($"{final} is not a final status");
            }
        }
    }
}

internal static partial class PaymentRecoveryLog
{
    [LoggerMessage(EventId = 1046, Level = LogLevel.Warning, Message = "{Dependency} unavailable, recovery paused for {Interval}")]
    internal static partial void Paused(ILogger logger, RecoveryDependency dependency, TimeSpan interval);

    [LoggerMessage(EventId = 1047, Level = LogLevel.Error, Message = "Recovery pass failed (queue {Queue}), retrying in {Interval}")]
    internal static partial void PassFailed(ILogger logger, Exception? exception, RecoveryDependency queue, TimeSpan interval);

    [LoggerMessage(EventId = 1048, Level = LogLevel.Information, Message = "Recovery queue {Queue}: captured={Captured}, declined={Declined}, voided={Voided}, skipped={Skipped}, previously resolved={PreviouslyResolved}")]
    internal static partial void Summary(ILogger logger, RecoveryDependency queue, int captured, int declined, int voided, int skipped, int previouslyResolved);

    [LoggerMessage(EventId = 1049, Level = LogLevel.Information, Message = "Payment {PaymentId} recovered as {Status}: {Reason}")]
    internal static partial void Recovered(ILogger logger, Guid paymentId, PaymentStatus status, string reason);

    [LoggerMessage(EventId = 1050, Level = LogLevel.Information, Message = "Payment {PaymentId} was previously resolved")]
    internal static partial void PreviouslyResolved(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1051, Level = LogLevel.Error, Message = "Failed to recover payment {PaymentId}")]
    internal static partial void RecoveryFailed(ILogger logger, Exception? exception, Guid paymentId);

    [LoggerMessage(EventId = 1052, Level = LogLevel.Error, Message = "Payment {PaymentId} needs manual recovery review after repeated failures")]
    internal static partial void ManualReview(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1061, Level = LogLevel.Warning, Message = "Payment {PaymentId} is voided, but the bank still owes a confirmation: {Reason}")]
    internal static partial void VoidOwed(ILogger logger, Guid paymentId, string reason);
}
