using System.Diagnostics;
using System.Threading.Channels;
using Confluent.Kafka;
using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Platform;

namespace Ledger.Service.Consuming;

/// <summary>
/// Writes the payments of one partition to the ledger, batch after batch, in a task of its own: a partition whose
/// writes are slow or fail holds up nobody but itself.
/// </summary>
/// <remarks>
/// <para>
/// One writer for one assignment of the partition, with an <see cref="Ownership"/> number of its own. A partition that
/// is revoked and comes back gets a new writer. The old one is given time to finish its batch before the partition goes
/// (<see cref="Stop"/>), but it may be late all the same: Kafka may take the partition without asking, or the database may
/// not hear the interruption. The consume loop commits the offsets of the writers of the current assignments alone, so
/// the one that finishes late has nowhere to put its own: committed, it would move the partition back behind what the
/// new writer, here or on another instance, has done since. Kafka would not object: it takes any offset from any member
/// of the group.
/// </para>
/// <para>
/// Two sides meet here. The consume loop adds messages, asks how many are unwritten and commits the position. The
/// task takes the messages in the order of the partition, writes them, a failed batch again and again before the next
/// one, and only then moves the position.
/// </para>
/// </remarks>
public sealed class PartitionWriter : IDisposable
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

    private readonly ConsumerOptions _options;
    private readonly ILedgerWriter _ledger;
    private readonly LedgerMetrics _metrics;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    // The first says: no more batches. The second comes RevokeWaitMs later and cuts off the statement being run.
    private readonly CancellationTokenSource _stop = new();
    private readonly CancellationTokenSource _interrupt;
    private readonly CancellationToken _stopping;
    private readonly CancellationToken _interrupted;

    // Two readers: the task, and Stop, which empties it.
    private readonly Channel<ReadMessage> _queue =
        Channel.CreateUnbounded<ReadMessage>(new UnboundedChannelOptions { SingleReader = false, SingleWriter = true });

    // Written by the task, read by the consume loop.
    private int _unwritten;
    private long _position = Offset.Unset;

    public PartitionWriter(
        TopicPartition partition, int ownership, ConsumerOptions options, ILedgerWriter ledger, LedgerMetrics metrics,
        TimeProvider time, ILogger logger)
    {
        Partition = partition;
        Ownership = ownership;
        _options = options;
        _ledger = ledger;
        _metrics = metrics;
        _time = time;
        _logger = logger;
        _interrupt = new CancellationTokenSource(Timeout.InfiniteTimeSpan, time);
        _stopping = _stop.Token;
        _interrupted = _interrupt.Token;
        Completion = Task.Run(RunAsync, CancellationToken.None);
    }

    public TopicPartition Partition { get; }

    /// <summary>The number of the assignment the writer works for. It tells the writers of one partition apart in the logs.</summary>
    public int Ownership { get; }

    /// <summary>Ends after <see cref="Stop"/> and not before: a writer does not give up on its own.</summary>
    public Task Completion { get; }

    /// <summary>Set by the consume loop: whether Kafka was told not to send more of the partition for now.</summary>
    public bool Paused { get; set; }

    /// <summary>Messages read from Kafka and not in the ledger yet, those of the batch being written included.</summary>
    public int Unwritten => Volatile.Read(ref _unwritten);

    /// <summary>The first message not in the ledger yet: everything before it is. Unset until the first message comes.</summary>
    public Offset Position => Volatile.Read(ref _position);

    /// <summary>Set by the consume loop: the position Kafka has been told.</summary>
    public Offset Committed { get; set; } = Offset.Unset;

    /// <summary>Leaves a payment for the next batch.</summary>
    /// <param name="trace">The span the payment comes from, if its trace is sampled.</param>
    public void Add(Offset offset, PaymentCaptured payment, ActivityContext trace = default) =>
        Add(new ReadMessage(offset, payment, Rejected: null, _time.GetTimestamp(), trace));

    /// <summary>
    /// Leaves an event that must not be booked for the next batch. It takes its turn with the payments: the offset passes
    /// it only once it is in rejected_events.
    /// </summary>
    public void Reject(Offset offset, RejectedEvent rejected, ActivityContext trace = default) =>
        Add(new ReadMessage(offset, Payment: null, rejected, _time.GetTimestamp(), trace));

    private void Add(ReadMessage message)
    {
        if (Committed == Offset.Unset)
        {
            Committed = message.Offset;
            Volatile.Write(ref _position, message.Offset);
        }

        Interlocked.Increment(ref _unwritten);
        _queue.Writer.TryWrite(message);
    }

    /// <summary>
    /// The partition goes to another owner, or the service stops. The statement being run has
    /// <see cref="ConsumerOptions.RevokeWaitMs"/> to finish, and then it is interrupted: nobody waits for a stuck database for
    /// long, and the writer does not hold its connection. No other statement is started. What waits behind it is let
    /// go at once: the next owner reads it again. <see cref="Completion"/> tells when the writer is through.
    /// </summary>
    /// <remarks>
    /// The ledger is right with the interrupted statement and without it: the payments it has written after all are
    /// skipped when the next owner reads them again, the ones it has not are written then.
    /// </remarks>
    public void Stop()
    {
        // Once: the next call would give the statement the whole time again.
        if (_stopping.IsCancellationRequested)
            return;

        _interrupt.CancelAfter(TimeSpan.FromMilliseconds(_options.RevokeWaitMs));
        _stop.Cancel();
        while (_queue.Reader.TryRead(out _)) { }
    }

    /// <summary>After <see cref="Completion"/>, not before: a wait on a token whose source is being disposed of may never end.</summary>
    public void Dispose()
    {
        _interrupt.Dispose();
        _stop.Dispose();
    }

    private async Task RunAsync()
    {
        var batch = new List<ReadMessage>();
        try
        {
            while (await _queue.Reader.WaitToReadAsync(_stopping))
            {
                await GatherAsync(batch);

                using (Trace(batch))
                {
                    while (!await TryWriteAsync(batch))
                        await Task.Delay(RetryDelay, _time, _stopping);
                }

                // Only now: the position passes a batch that is in the ledger.
                Volatile.Write(ref _position, batch[^1].Offset + 1);
                Interlocked.Add(ref _unwritten, -batch.Count);
                batch.Clear();
            }
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
        {
            // Revoked or shut down. What is not written is not committed: the next owner reads it again.
        }
    }

    private async Task GatherAsync(List<ReadMessage> batch)
    {
        // The first payment waits for others, MaxBatchDelayMs at most, counted from the moment it was read. While a batch
        // is being written the next one gathers, so under load the wait is short, and a writer that is behind does not
        // wait at all.
        _queue.Reader.TryPeek(out var first);
        var wait = TimeSpan.FromMilliseconds(_options.MaxBatchDelayMs) - _time.GetElapsedTime(first.ReadAt);
        if (wait > TimeSpan.Zero && Unwritten < _options.BatchSize)
            await Task.Delay(wait, _time, _stopping);

        while (batch.Count < _options.BatchSize && _queue.Reader.TryRead(out var payment))
            batch.Add(payment);
    }

    /// <summary>
    /// The batch in the traces of its payments, or nothing if none is sampled. One span for all the attempts, the statement
    /// of each a child of its own. It begins when the first payment was read and not with the statement: before it the
    /// payment was in Kafka, and between the two it waited for others or for the batch ahead of it.
    /// </summary>
    private Activity? Trace(List<ReadMessage> batch)
    {
        if (batch.Count == 0) // stopped while it was being gathered
            return null;

        var activity = MessageTrace.StartBatch(LedgerTelemetry.ActivitySource, "ledger batch", ActivityKind.Consumer,
            batch.Select(message => message.Trace), _time.GetUtcNow() - _time.GetElapsedTime(batch[0].ReadAt));
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", Partition.Topic);
        activity?.SetTag("messaging.destination.partition.id", Partition.Partition.Value);
        activity?.SetTag("messaging.batch.message_count", batch.Count);
        return activity;
    }

    private async Task<bool> TryWriteAsync(List<ReadMessage> batch)
    {
        // Stopped since the batch was gathered, or while it was: it may even be empty. A partition revoked a moment
        // later gets the statement all the same, as one that was being run: see Stop.
        _stopping.ThrowIfCancellationRequested();

        var payments = new List<PaymentCaptured>(batch.Count);
        foreach (var message in batch)
            if (message.Payment is { } payment)
                payments.Add(payment);

        List<RejectedEvent> rejected = [.. batch.Select(message => message.Rejected).OfType<RejectedEvent>()];

        var partition = Partition.Partition.Value;
        try
        {
            // First, so that a failure here does not make the payments of the batch look like repeats at the next attempt.
            if (rejected.Count > 0)
                await _ledger.RejectAsync(rejected, _interrupted);

            if (payments.Count == 0)
                return true;

            var started = _time.GetTimestamp();
            var applied = await _ledger.WriteBatchAsync(partition, payments, _interrupted);

            // How long the payments took to get here. A batch with repeats in it is left out: the ledger does not say
            // which payments were repeats, and the delay of a repeat is its age, not its way to the ledger. Repeats come
            // only after a failure, so under normal load every payment is counted.
            if (applied == payments.Count)
                _metrics.PaymentsWritten(partition, payments, _time.GetUtcNow());

            _metrics.BatchWritten(partition, payments.Count, applied, _time.GetElapsedTime(started));
            return true;
        }
        catch (Exception e) when (!_stopping.IsCancellationRequested)
        {
            PartitionWriterLog.WriteFailed(_logger, e, payments.Count, rejected.Count, partition);
            return false;
        }
        catch (Exception e)
        {
            // Failed or interrupted, and not this writer's to try again: the next owner of the partition does it.
            PartitionWriterLog.GivenUp(_logger, e, partition, payments.Count, rejected.Count, Ownership);
            throw new OperationCanceledException(_stopping);
        }
    }

    private readonly record struct ReadMessage(Offset Offset, PaymentCaptured? Payment, RejectedEvent? Rejected, long ReadAt, ActivityContext Trace);
}

internal static partial class PartitionWriterLog
{
    [LoggerMessage(EventId = 1013, Level = LogLevel.Error, Message = "Failed to write a batch of {Count} payments and {Rejected} rejected events for partition {Partition}, retrying")]
    internal static partial void WriteFailed(ILogger logger, Exception? exception, int count, int rejected, int partition);

    [LoggerMessage(EventId = 1015, Level = LogLevel.Warning, Message = "Gave partition {Partition} up before its last {Count} payments and {Rejected} rejected events were written (ownership {Ownership}): the next owner reads them again")]
    internal static partial void GivenUp(ILogger logger, Exception? exception, int partition, int count, int rejected, int ownership);
}
