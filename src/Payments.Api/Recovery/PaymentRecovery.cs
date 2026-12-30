using Microsoft.Extensions.Options;
using Npgsql;
using OpenTelemetry;
using Payments.Api.Database;
using Payments.Api.Payments;
using Payments.Api.Telemetry;
using System.Diagnostics;

namespace Payments.Api.Recovery;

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

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var _ = await AdvisoryLeaderLock
            .AcquireAsync(leaderDataSource?.Value ?? dataSource, AdvisoryLockKeys.PaymentRecovery, "Payment Recovery", logger, stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var batch = await FindStaleBatchAsync(stoppingToken);
                var pass = await RecoverBatchAsync(batch, stoppingToken);
                await ReportOldestInProgressAsync(stoppingToken);

                if (pass.BankUnavailable || pass.AntifraudUnavailable)
                {
                    PaymentRecoveryLog.Paused(logger,
                        pass.BankUnavailable ? "Bank" : "Antifraud", settings.Interval);
                    await Task.Delay(settings.Interval, timeProvider, stoppingToken);
                }
                else if (batch.Count < settings.BatchSize || !pass.MadeProgress)
                {
                    // Take the next batch at once only if this one was full and moved something:
                    // a full batch of payments that fail every time would otherwise spin with no pause.
                    await Task.Delay(settings.Interval, timeProvider, stoppingToken);
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                PaymentRecoveryLog.PassFailed(logger, e, settings.Interval);
                await Task.Delay(settings.Interval, timeProvider, stoppingToken);
            }
        }
    }

    private async Task<IReadOnlyList<Payment>> FindStaleBatchAsync(CancellationToken stoppingToken)
    {
        // The poll runs every Interval and is usually empty: without this, every poll is a separate one-span trace.
        using (SuppressInstrumentationScope.Begin())
            return await store.FindStaleInProgressAsync(settings.StaleAfter, settings.BatchSize, stoppingToken);
    }

    // After the pass, so that the gauge shows what recovery left: a payment it has just finished no longer counts.
    // Every Interval at least, also while the bank or the antifraud is down: that is when payments wait longest.
    private async Task ReportOldestInProgressAsync(CancellationToken stoppingToken)
    {
        using (SuppressInstrumentationScope.Begin())
        {
            var (created, authorized) = await store.FindOldestInProgressAsync(stoppingToken);
            metrics.InProgressOldest(created, authorized);
            metrics.RecoveryManualReview(await store.CountRecoveryManualReviewAsync(stoppingToken));
        }
    }

    private async Task<RecoveryPass> RecoverBatchAsync(IReadOnlyList<Payment> batch, CancellationToken stoppingToken)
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
        activity?.SetTag("recovery.batch.size", batch.Count);

        await Parallel.ForEachAsync(batch, parallelOptions, async (payment, ct)
            => await RecoverAsync(payment, saga, pass, ct));

        if (pass.BankUnavailable)
            activity?.SetStatus(ActivityStatusCode.Error, "bank unavailable");
        else if (pass.AntifraudUnavailable)
            activity?.SetStatus(ActivityStatusCode.Error, "antifraud unavailable");

        activity?.SetTag("recovery.captured", pass.Captured);
        activity?.SetTag("recovery.declined", pass.Declined);
        activity?.SetTag("recovery.voided", pass.Voided);
        activity?.SetTag("recovery.skipped", pass.Skipped);
        activity?.SetTag("recovery.previously_resolved", pass.PreviouslyResolved);

        PaymentRecoveryLog.Summary(logger,
                pass.Captured, pass.Declined, pass.Voided, pass.Skipped, pass.PreviouslyResolved);

        return pass;
    }

    private async Task RecoverAsync(Payment payment, PaymentSaga saga, RecoveryPass pass, CancellationToken cancellationToken)
    {
        // The circuit to the bank or to the antifraud is open: the rest of the batch is not sent to them.
        if (Volatile.Read(ref pass.BankUnavailable) || Volatile.Read(ref pass.AntifraudUnavailable))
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
                        Volatile.Write(ref pass.BankUnavailable, true);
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
                    // drill, docs/load-testing.md). The antifraud is down when its circuit is open: the breaker of
                    // HttpAntifraud opens on half of the checks failing.
                    if (result.AntifraudDown)
                        Volatile.Write(ref pass.AntifraudUnavailable, true);
                    Interlocked.Increment(ref pass.Skipped);
                    break;

                case SagaStep.OwesVoid:
                    // Its own attempts and pauses, and the pass goes on: the void goes through the pipeline of the
                    // merchant, whose failures say nothing of the bank for the others. If the bank is down for all, the
                    // lookups open the shared circuit, and that stops the pass.
                    PaymentRecoveryLog.VoidOwed(logger, payment.Id, result.Reason);
                    await DeferAsync(payment, pass, cancellationToken);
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
        public bool BankUnavailable, AntifraudUnavailable;

        /// <summary>
        /// At least one payment left the queue, so the next batch is not the same one.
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
    internal static partial void Paused(ILogger logger, string dependency, TimeSpan interval);

    [LoggerMessage(EventId = 1047, Level = LogLevel.Error, Message = "Разбор батча сломался, ретрай через {Interval}.")]
    internal static partial void PassFailed(ILogger logger, Exception? exception, TimeSpan interval);

    [LoggerMessage(EventId = 1048, Level = LogLevel.Information, Message = "Всего платежей: проведено={Captured}, отклонено={Declined}, отменено={Voided}, пропущено={Skipped}, обработаны ранее={PreviouslyResolved}.")]
    internal static partial void Summary(ILogger logger, int captured, int declined, int voided, int skipped, int previouslyResolved);

    [LoggerMessage(EventId = 1049, Level = LogLevel.Information, Message = "Payment {PaymentId} recovered as {Status}: {Reason}")]
    internal static partial void Recovered(ILogger logger, Guid paymentId, PaymentStatus status, string reason);

    [LoggerMessage(EventId = 1050, Level = LogLevel.Information, Message = "Payment {PaymentId} was previously resolved")]
    internal static partial void PreviouslyResolved(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1051, Level = LogLevel.Error, Message = "Ошибка при восстановлении платежа {PaymentId}")]
    internal static partial void RecoveryFailed(ILogger logger, Exception? exception, Guid paymentId);

    [LoggerMessage(EventId = 1052, Level = LogLevel.Error, Message = "Payment {PaymentId} needs manual recovery review after repeated failures")]
    internal static partial void ManualReview(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1061, Level = LogLevel.Warning, Message = "Payment {PaymentId} is voided, but the bank still owes a confirmation: {Reason}")]
    internal static partial void VoidOwed(ILogger logger, Guid paymentId, string reason);
}
