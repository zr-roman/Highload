using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using Microsoft.Extensions.Options;
using Npgsql;
using OpenTelemetry;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

/// <summary>
/// The group insert: requests leave their payments in a bounded queue, one writer takes what has gathered within the
/// window and inserts it with one statement, and each request gets the answer about its own payment.
/// </summary>
/// <remarks>
/// One batch at a time: while it is being written the next one gathers, so the batches grow by themselves when the
/// database slows down, and the window matters only when it is fast.
/// A payment is in the queue or in a statement, never in between: a request cancelled before its batch is made up is
/// left out of it, and from then on its cancellation is not looked at, because the row may be written already.
/// On shutdown the web server stops first and waits for its requests, then this service (hosted services stop in the
/// reverse order): the queue takes nothing more, and what is in it is written without waiting for the window.
/// A writer that dies stops the service, and the web server would wait for the requests in the queue until the timeout
/// of the shutdown, 30 s: they get the error at once instead.
/// </remarks>
public sealed class PaymentInsertBatcher : BackgroundService
{
    private readonly PaymentStore store;
    private readonly PaymentInserter inserter;
    private readonly InsertBatchingOptions settings;
    private readonly TimeProvider timeProvider;
    private readonly InsertBatchingMetrics metrics;
    private readonly ILogger<PaymentInsertBatcher> logger;
    private readonly Channel<Waiting> queue;

    public PaymentInsertBatcher(
        PaymentStore store, PaymentInserter inserter, IOptions<InsertBatchingOptions> options, TimeProvider timeProvider,
        InsertBatchingMetrics metrics, ILogger<PaymentInsertBatcher> logger)
    {
        this.store = store;
        this.inserter = inserter;
        settings = options.Value;
        this.timeProvider = timeProvider;
        this.metrics = metrics;
        this.logger = logger;
        queue = Channel.CreateBounded<Waiting>(new BoundedChannelOptions(settings.QueueCapacity) { SingleReader = true });

        // Switched off, there is no writer: a payment is refused from the start and does not wait for an answer in vain.
        if (!settings.Enabled)
            queue.Writer.TryComplete();

        metrics.ObserveQueue(() => queue.Reader.Count);
    }

    /// <summary>
    /// Queues the payment for the next batch. False if the queue is full, the writer has stopped or the group insert is
    /// off: nothing is written, and the client may repeat the request.
    /// </summary>
    /// <param name="inserted">As <see cref="PaymentStore.TryInsertAsync"/>: false if its idempotency key was taken.</param>
    public bool TryInsert(Payment payment, CancellationToken cancellationToken, [NotNullWhen(true)] out Task<bool>? inserted)
    {
        // The client has gone already: no place in the queue for nobody.
        if (cancellationToken.IsCancellationRequested)
        {
            inserted = Task.FromCanceled<bool>(cancellationToken);
            return true;
        }

        var waiting = new Waiting(payment, timeProvider.GetTimestamp(), Activity.Current?.Context ?? default, cancellationToken);
        if (!queue.Writer.TryWrite(waiting))
        {
            metrics.Overflow();
            inserted = null;
            return false;
        }

        inserted = waiting.Inserted.Task;
        return true;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!settings.Enabled)
            return;

        var batch = new List<Waiting>(settings.MaxBatchSize);
        try
        {
            await WriteBatchesAsync(batch, stoppingToken);
        }
        catch (Exception e)
        {
            // The host logs the error and stops. Completed first: a payment that comes now is refused, not left behind.
            queue.Writer.TryComplete(e);
            Fail(batch, e);
            while (queue.Reader.TryRead(out var waiting))
                waiting.Inserted.TrySetException(e);
            throw;
        }
    }

    private async Task WriteBatchesAsync(List<Waiting> batch, CancellationToken stoppingToken)
    {
        using var window = new BatchWindow(settings.Window, timeProvider);
        await using var stopping = stoppingToken.Register(() => queue.Writer.TryComplete());

        // Without the token: once the queue is completed, the loop ends when it is empty.
        while (await queue.Reader.WaitToReadAsync(CancellationToken.None))
        {
            // The window opens when the first payment comes: one that has waited for the previous batch waits no more.
            if (queue.Reader.Count < settings.MaxBatchSize && queue.Reader.TryPeek(out var first))
                await window.WaitAsync(settings.Window - timeProvider.GetElapsedTime(first.Queued), stoppingToken);

            Take(batch);
            if (batch.Count > 0)
                await InsertAsync(batch);
            batch.Clear();
        }
    }

    private void Take(List<Waiting> batch)
    {
        while (batch.Count < settings.MaxBatchSize && queue.Reader.TryRead(out var waiting))
        {
            if (waiting.Cancellation.IsCancellationRequested)
                waiting.Inserted.TrySetCanceled(waiting.Cancellation);
            else
                batch.Add(waiting);
        }
    }

    // An error of the database is the answer to the requests of the batch, and the writer goes on.
    private async Task InsertAsync(List<Waiting> batch)
    {
        var sent = timeProvider.GetTimestamp();
        try
        {
            using var _ = Trace(batch, out var activity);
            using (activity)
            {
                var payments = batch.ConvertAll(waiting => waiting.Payment);
                var inserted = await UnknownOutcome.RetryOnceAsync(
                    () => store.InsertBatchAsync(payments, CancellationToken.None), Retrying);

                foreach (var waiting in batch)
                    waiting.Inserted.TrySetResult(inserted.Contains(waiting.Payment.Id));
            }

            metrics.Batch(batch.Count);
        }
        catch (PostgresException e) when (batch.Count == 1 && PaymentInserter.IsWrittenAlready(e))
        {
            batch[0].Inserted.TrySetResult(false);
        }
        catch (PostgresException e) when (batch.Count > 1 && IsOfOneRow(e))
        {
            // One row the database refuses fails the statement, and with it the payments of others: each on its own then.
            metrics.Split();
            PaymentInsertBatcherLog.Split(logger, e, batch.Count);
            foreach (var waiting in batch)
                await InsertAloneAsync(waiting);
            return;
        }
        catch (Exception e)
        {
            Fail(batch, e);
        }

        foreach (var waiting in batch)
            metrics.Waited(timeProvider.GetElapsedTime(waiting.Queued, sent));

        void Retrying(Exception e)
        {
            metrics.OutcomeUnknown();
            PaymentInsertBatcherLog.Retrying(logger, e, batch.Count);
        }
    }

    private async Task InsertAloneAsync(Waiting waiting)
    {
        var sent = timeProvider.GetTimestamp();
        try
        {
            waiting.Inserted.TrySetResult(await inserter.TryInsertAsync(waiting.Payment, CancellationToken.None));
        }
        catch (Exception e)
        {
            waiting.Inserted.TrySetException(e);
        }

        metrics.Waited(timeProvider.GetElapsedTime(waiting.Queued, sent));
    }

    private static void Fail(List<Waiting> batch, Exception e)
    {
        foreach (var waiting in batch)
            waiting.Inserted.TrySetException(e);
    }

    // Data exceptions and broken constraints. Not a timeout or a lack of resources: those would come again for every row.
    private static bool IsOfOneRow(PostgresException e) =>
        e.SqlState.StartsWith("22", StringComparison.Ordinal) || e.SqlState.StartsWith("23", StringComparison.Ordinal);

    // The writer belongs to no request. The statement becomes a child of the first sampled one, with links to the others;
    // with none of them sampled it is not traced, or every batch would be a trace of its own.
    private static IDisposable? Trace(List<Waiting> batch, out Activity? activity)
    {
        activity = null;
        var sampled = batch.FindAll(waiting => waiting.Trace.TraceFlags.HasFlag(ActivityTraceFlags.Recorded));
        if (sampled.Count == 0)
            return SuppressInstrumentationScope.Begin();

        activity = PaymentsTelemetry.ActivitySource.StartActivity(
            "payment insert batch", ActivityKind.Internal, sampled[0].Trace, links: sampled.Skip(1).Select(waiting => new ActivityLink(waiting.Trace)));
        activity?.SetTag("batch.size", batch.Count);
        return null;
    }

    private sealed record Waiting(Payment Payment, long Queued, ActivityContext Trace, CancellationToken Cancellation)
    {
        // Asynchronously: the saga of a request must not run on the writer before the other requests have their answers.
        public TaskCompletionSource<bool> Inserted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

internal static partial class PaymentInsertBatcherLog
{
    [LoggerMessage(EventId = 1062, Level = LogLevel.Warning, Message = "The insert of {Count} payments ended without an answer, sending it once more")]
    internal static partial void Retrying(ILogger logger, Exception exception, int count);

    [LoggerMessage(EventId = 1063, Level = LogLevel.Warning, Message = "The database refused a row of a batch, inserting its {Count} payments one by one")]
    internal static partial void Split(ILogger logger, Exception exception, int count);
}
