using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

/// <summary>
/// The group write of one transition: sagas leave their payments in a queue, one writer takes what has gathered and
/// writes it with one statement, and each saga hears whether its own payment is written.
/// </summary>
/// <remarks>
/// No window, unlike <see cref="PaymentInsertBatcher"/>: a batch is what has gathered while the one before it was being
/// written. A payment makes two transitions, and a window would be added to its latency twice.
/// The queue has no limit of its own: a request has one payment and waits for its answer, so there are never more entries
/// than requests in hand. Refusing one here would not help either: the bank holds the money already.
/// A batch passes over the payments whose rows another transaction holds (<see cref="PaymentStore"/>): one held by
/// recovery or by hand does not hold up the others, and its saga writes it on its own (<see cref="PaymentTransitions"/>).
/// On shutdown the web server stops first and waits for its requests, then this service: what is in the queue is written,
/// and a saga that comes later writes on its own. A writer that dies stops the service, and those who wait get its error.
/// </remarks>
/// <typeparam name="T">What the statement needs to know of a payment.</typeparam>
public abstract class TransitionBatcher<T> : BackgroundService
{
    private readonly string status;
    private readonly TransitionBatchingOptions settings;
    private readonly TimeProvider timeProvider;
    private readonly TransitionBatchingMetrics metrics;
    private readonly ILogger logger;
    private readonly Channel<Waiting> queue = Channel.CreateUnbounded<Waiting>(new UnboundedChannelOptions { SingleReader = true });

    private protected TransitionBatcher(
        PaymentStatus to, IOptions<TransitionBatchingOptions> options, TimeProvider timeProvider, TransitionBatchingMetrics metrics, ILogger logger)
    {
        status = to.ToDb();
        settings = options.Value;
        this.timeProvider = timeProvider;
        this.metrics = metrics;
        this.logger = logger;

        // Switched off, there is no writer: nobody waits for one in vain.
        if (!settings.Enabled)
            queue.Writer.TryComplete();
    }

    /// <summary>Leaves the payment for the next batch. False if there is no writer, switched off or stopped: nothing is written.</summary>
    /// <remarks>No cancellation: the saga has none either once the bank is called (<see cref="PaymentSaga.RunAsync"/>).</remarks>
    public bool TryWrite(T transition, [NotNullWhen(true)] out Task<BatchedTransition>? written)
    {
        var waiting = new Waiting(transition, timeProvider.GetTimestamp(), Activity.Current?.Context ?? default);
        written = queue.Writer.TryWrite(waiting) ? waiting.Written.Task : null;
        return written is not null;
    }

    /// <summary>One statement for the batch; returns the ids of the payments it has written.</summary>
    protected abstract Task<IReadOnlySet<Guid>> MarkAsync(IReadOnlyCollection<T> batch);

    protected abstract Guid PaymentOf(T transition);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<Waiting>(settings.MaxBatchSize);
        try
        {
            await using var stopping = stoppingToken.Register(() => queue.Writer.TryComplete());

            // Without the token: once the queue is completed, the loop ends when it is empty.
            while (await queue.Reader.WaitToReadAsync(CancellationToken.None))
            {
                while (batch.Count < settings.MaxBatchSize && queue.Reader.TryRead(out var waiting))
                    batch.Add(waiting);

                await WriteAsync(batch);
                batch.Clear();
            }
        }
        catch (Exception e)
        {
            // The host logs the error and stops. Completed first: a payment that comes now is refused, not left behind.
            queue.Writer.TryComplete(e);
            Fail(batch, e);
            while (queue.Reader.TryRead(out var waiting))
                waiting.Written.TrySetException(e);
            throw;
        }
    }

    // An error of the database is the answer to the sagas of the batch, and the writer goes on.
    private async Task WriteAsync(List<Waiting> batch)
    {
        foreach (var waiting in batch)
            metrics.Waited(status, timeProvider.GetElapsedTime(waiting.Queued));

        var sentAgain = false;
        try
        {
            using (WriteBatch.Trace($"payment {status} batch", batch.ConvertAll(waiting => waiting.Trace)))
            {
                var transitions = batch.ConvertAll(waiting => waiting.Transition);
                var written = await UnknownOutcome.RetryOnceAsync(() => MarkAsync(transitions), Retrying);
                metrics.Batch(status, batch.Count);

                foreach (var waiting in batch)
                    waiting.Written.TrySetResult(new BatchedTransition(written.Contains(PaymentOf(waiting.Transition)), sentAgain));
            }
        }
        catch (PostgresException e) when (batch.Count > 1 && WriteBatch.IsOfOneRow(e))
        {
            // Nothing is written. Each saga writes on its own then, and the error comes back to the one it belongs to.
            TransitionBatcherLog.Refused(logger, e, status, batch.Count);
            foreach (var waiting in batch)
                waiting.Written.TrySetResult(new BatchedTransition(IsWritten: false, sentAgain));
        }
        catch (Exception e)
        {
            Fail(batch, e);
        }

        void Retrying(Exception e)
        {
            sentAgain = true;
            metrics.OutcomeUnknown(status);
            TransitionBatcherLog.Retrying(logger, e, status, batch.Count);
        }
    }

    private static void Fail(List<Waiting> batch, Exception e)
    {
        foreach (var waiting in batch)
            waiting.Written.TrySetException(e);
    }

    private sealed record Waiting(T Transition, long Queued, ActivityContext Trace)
    {
        // Asynchronously: the saga of a request must not run on the writer before the others have their answers.
        public TaskCompletionSource<BatchedTransition> Written { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

/// <summary>
/// What a batch did for a payment. Not written: its row was held by another transaction or is no longer in the source
/// status, or the database refused the batch.
/// </summary>
/// <param name="SentAgain">The first answer was lost: a payment not written now may have been written then.</param>
public readonly record struct BatchedTransition(bool IsWritten, bool SentAgain);

/// <summary>The writer of 'authorized'.</summary>
public sealed class AuthorizedBatcher(
    PaymentStore store, IOptions<TransitionBatchingOptions> options, TimeProvider timeProvider, TransitionBatchingMetrics metrics,
    ILogger<AuthorizedBatcher> logger)
    : TransitionBatcher<Guid>(PaymentStatus.Authorized, options, timeProvider, metrics, logger)
{
    protected override Task<IReadOnlySet<Guid>> MarkAsync(IReadOnlyCollection<Guid> batch) =>
        store.MarkAuthorizedBatchAsync(batch, CancellationToken.None);

    protected override Guid PaymentOf(Guid paymentId) => paymentId;
}

/// <summary>The writer of 'captured'.</summary>
public sealed class CapturedBatcher(
    PaymentStore store, IOptions<TransitionBatchingOptions> options, TimeProvider timeProvider, TransitionBatchingMetrics metrics,
    ILogger<CapturedBatcher> logger)
    : TransitionBatcher<Capture>(PaymentStatus.Captured, options, timeProvider, metrics, logger)
{
    protected override Task<IReadOnlySet<Guid>> MarkAsync(IReadOnlyCollection<Capture> batch) =>
        store.MarkCapturedBatchAsync(batch, CancellationToken.None);

    protected override Guid PaymentOf(Capture capture) => capture.PaymentId;
}

/// <summary>A capture to write: what <see cref="PaymentStore.MarkCapturedAsync"/> takes.</summary>
/// <param name="TraceParent">The trace of its payment: the statement of the batch runs in the trace of one of them at most.</param>
public sealed record Capture(Guid PaymentId, long Fee, string MessageKey, string? TraceParent = null);

internal static partial class TransitionBatcherLog
{
    [LoggerMessage(EventId = 1066, Level = LogLevel.Warning, Message = "The transition of {Count} payments to '{Status}' ended without an answer, sending it once more")]
    internal static partial void Retrying(ILogger logger, Exception exception, string status, int count);

    [LoggerMessage(EventId = 1067, Level = LogLevel.Warning, Message = "The database refused a batch of transitions to '{Status}', its {Count} payments are written one by one")]
    internal static partial void Refused(ILogger logger, Exception exception, string status, int count);
}
