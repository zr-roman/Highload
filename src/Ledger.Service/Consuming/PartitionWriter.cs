using System.Threading.Channels;
using Confluent.Kafka;
using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;

namespace Ledger.Service.Consuming;

/// <summary>
/// Writes the payments of one partition to the ledger, batch after batch, in a task of its own: a partition whose
/// writes are slow or fail holds up nobody but itself.
/// </summary>
/// <remarks>
/// <para>
/// One writer for one assignment of the partition, with an <see cref="Ownership"/> number of its own. A partition that
/// is revoked and comes back gets a new writer, although the old one may still be in the middle of a batch. The consume
/// loop commits the offsets of the writers of the current assignments alone, so the one that finishes late has nowhere
/// to put its own: committed, it would move the partition back behind what the new writer, here or on
/// another instance, has done since. Kafka would not object: it takes any offset from any member of the group.
/// </para>
/// <para>
/// Two sides meet here. The consume loop adds messages, asks how many are unwritten and commits the position. The
/// task takes the messages in the order of the partition, writes them, a failed batch again and again before the next
/// one, and only then moves the position.
/// </para>
/// </remarks>
public sealed class PartitionWriter
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

    private readonly ConsumerOptions _options;
    private readonly ILedgerWriter _ledger;
    private readonly LedgerMetrics _metrics;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly CancellationToken _shutdown;
    private readonly CancellationTokenSource _stop;
    private readonly CancellationToken _stopping;

    // Two readers: the task, and Stop, which empties it.
    private readonly Channel<ReadPayment> _queue =
        Channel.CreateUnbounded<ReadPayment>(new UnboundedChannelOptions { SingleReader = false, SingleWriter = true });

    // Written by the task, read by the consume loop.
    private int _unwritten;
    private long _position = Offset.Unset;

    /// <param name="shutdown">Cancels the statement being run as well; <see cref="Stop"/> lets it finish.</param>
    public PartitionWriter(
        TopicPartition partition, int ownership, ConsumerOptions options, ILedgerWriter ledger, LedgerMetrics metrics,
        TimeProvider time, ILogger logger, CancellationToken shutdown)
    {
        Partition = partition;
        Ownership = ownership;
        _options = options;
        _ledger = ledger;
        _metrics = metrics;
        _time = time;
        _logger = logger;
        _shutdown = shutdown;
        _stop = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        _stopping = _stop.Token;
        Completion = Task.Run(RunAsync, CancellationToken.None);
    }

    public TopicPartition Partition { get; }

    /// <summary>The number of the assignment the writer works for. It tells the writers of one partition apart in the logs.</summary>
    public int Ownership { get; }

    /// <summary>Ends after <see cref="Stop"/> or the shutdown and not before: a writer does not give up on its own.</summary>
    public Task Completion { get; }

    /// <summary>Set by the consume loop: whether Kafka was told not to send more of the partition for now.</summary>
    public bool Paused { get; set; }

    /// <summary>Messages read from Kafka and not in the ledger yet, those of the batch being written included.</summary>
    public int Unwritten => Volatile.Read(ref _unwritten);

    /// <summary>The first message not in the ledger yet: everything before it is. Unset until the first message comes.</summary>
    public Offset Position => Volatile.Read(ref _position);

    /// <summary>Set by the consume loop: the position Kafka has been told.</summary>
    public Offset Committed { get; set; } = Offset.Unset;

    /// <summary>
    /// Leaves a message for the next batch. <paramref name="payment"/> is null for one that is not a payment: there is
    /// nothing to write, but the offset has to pass it.
    /// </summary>
    public void Add(Offset offset, PaymentCaptured? payment)
    {
        if (Committed == Offset.Unset)
        {
            Committed = offset;
            Volatile.Write(ref _position, offset);
        }

        Interlocked.Increment(ref _unwritten);
        _queue.Writer.TryWrite(new ReadPayment(offset, payment, _time.GetTimestamp()));
    }

    /// <summary>
    /// The partition is not this writer's any more. The statement being run is left to finish, for the ledger is right with
    /// it and without it: the payments it writes are skipped when the next owner reads them again, the ones it does not
    /// are written then. No other statement is started. What waits behind it is let go at once: while the database is stuck,
    /// partitions may leave and come back many times, and every time a writer would stay with all it had read.
    /// </summary>
    public void Stop()
    {
        try
        {
            _stop.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The writer has ended already: the shutdown came first, or this is not the first call.
        }

        while (_queue.Reader.TryRead(out _)) { }
    }

    // Both: the first is linked to the second and follows it, a moment later.
    private bool Stopping => _stopping.IsCancellationRequested || _shutdown.IsCancellationRequested;

    private async Task RunAsync()
    {
        var batch = new List<ReadPayment>();
        try
        {
            while (await _queue.Reader.WaitToReadAsync(_stopping))
            {
                await GatherAsync(batch);

                while (!await TryWriteAsync(batch))
                    await Task.Delay(RetryDelay, _time, _stopping);

                // Only now: the position passes a batch that is in the ledger.
                Volatile.Write(ref _position, batch[^1].Offset + 1);
                Interlocked.Add(ref _unwritten, -batch.Count);
                batch.Clear();
            }
        }
        catch (OperationCanceledException) when (Stopping)
        {
            // Revoked or shut down. What is not written is not committed: the next owner reads it again.
        }
        finally
        {
            // Without it the shutdown token would keep a source for every assignment until the service stops. Here and not in
            // Stop: a wait that begins while its source is being disposed of may never hear of the cancellation, and the
            // writer would not end.
            _stop.Dispose();
        }
    }

    private async Task GatherAsync(List<ReadPayment> batch)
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

    private async Task<bool> TryWriteAsync(List<ReadPayment> batch)
    {
        // Stopped since the batch was gathered, or while it was: it may even be empty. A partition revoked a moment
        // later gets the statement all the same, which does no harm: see Stop.
        _stopping.ThrowIfCancellationRequested();

        var payments = new List<PaymentCaptured>(batch.Count);
        foreach (var message in batch)
            if (message.Payment is { } payment)
                payments.Add(payment);

        if (payments.Count == 0)
            return true;

        var partition = Partition.Partition.Value;
        try
        {
            var started = _time.GetTimestamp();
            var applied = await _ledger.WriteBatchAsync(partition, payments, _shutdown);

            // How long the payments took to get here. A batch with repeats in it is left out: the ledger does not say
            // which payments were repeats, and the delay of a repeat is its age, not its way to the ledger. Repeats come
            // only after a failure, so under normal load every payment is counted.
            if (applied == payments.Count)
                _metrics.PaymentsWritten(partition, payments, _time.GetUtcNow());

            _metrics.BatchWritten(partition, payments.Count, applied, _time.GetElapsedTime(started));

            if (_stopping.IsCancellationRequested && !_shutdown.IsCancellationRequested)
                PartitionWriterLog.WrittenLate(_logger, payments.Count, partition, Ownership);

            return true;
        }
        catch (Exception e) when (!Stopping)
        {
            PartitionWriterLog.WriteFailed(_logger, e, payments.Count, partition);
            return false;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Not this writer's to try again: the next owner of the partition reads the batch and writes it.
            PartitionWriterLog.GivenUp(_logger, e, partition, payments.Count, Ownership);
            throw new OperationCanceledException(_stopping);
        }
    }

    private readonly record struct ReadPayment(Offset Offset, PaymentCaptured? Payment, long ReadAt);
}

internal static partial class PartitionWriterLog
{
    [LoggerMessage(EventId = 1013, Level = LogLevel.Error, Message = "Failed to write a batch of {Count} payments for partition {Partition}, retrying")]
    internal static partial void WriteFailed(ILogger logger, Exception? exception, int count, int partition);

    [LoggerMessage(EventId = 1014, Level = LogLevel.Information, Message = "Wrote the last {Count} payments of partition {Partition} after it was revoked (ownership {Ownership}): their offset is not committed, the next owner skips them")]
    internal static partial void WrittenLate(ILogger logger, int count, int partition, int ownership);

    [LoggerMessage(EventId = 1015, Level = LogLevel.Information, Message = "Gave partition {Partition} up without its last {Count} payments (ownership {Ownership}): the next owner reads them again")]
    internal static partial void GivenUp(ILogger logger, Exception? exception, int partition, int count, int ownership);
}
