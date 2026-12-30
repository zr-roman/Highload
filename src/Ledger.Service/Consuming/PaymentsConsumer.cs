using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Microsoft.Extensions.Options;
using Platform;
using System.Text;
using System.Text.Json;

namespace Ledger.Service.Consuming;

/// <summary>
/// Reads payments.captured and hands the payments of every partition to its <see cref="PartitionWriter"/>, which writes
/// them to the ledger in batches. Kafka gives each partition to exactly one consumer of the group, so every partition,
/// together with its sub-accounts of merchants, clearing and fees, has a single writer: there are no lock queues
/// on hot rows (experiments 4 and 5). Run a second instance and Kafka splits the partitions between them.
/// </summary>
/// <remarks>
/// <para>
/// One consumer and one loop for all the partitions of an instance; only the writes run side by side. The loop never
/// waits for the database: a partition whose writer is behind is paused at <see cref="ConsumerOptions.MaxUnwrittenPerPartition"/>
/// messages, and the others are read on. Before stage 7 the loop wrote the partitions in turn, and a slow one held up
/// all of them (load tests, stage 3, step 7).
/// </para>
/// <para>
/// The offset of a batch is committed only after the batch is in the database. A crash in between means the batch is
/// read again, and processed_payments turns the repeat into a no-op: at-least-once delivery plus idempotent processing
/// gives an effectively-once result.
/// </para>
/// </remarks>
public class PaymentsConsumer(
    IConfiguration configuration,
    IOptions<ConsumerOptions> options,
    ILedgerWriter ledger,
    LedgerMetrics metrics,
    TimeProvider time,
    ILogger<PaymentsConsumer> logger) : BackgroundService
{
    // How often the consume loop reports the lag of its partitions; metrics are exported far less often anyway.
    private static readonly TimeSpan LagInterval = TimeSpan.FromSeconds(1);

    // How long a partition waits besides RevokeWaitMs for a statement that was interrupted. The database cancels it in
    // milliseconds. One that does not answer may take much longer, for Npgsql asks for the cancellation over a connection of
    // its own: 30 s with the default Timeout of 15 s (docs/load-testing.md). Nobody waits for that: the writer ends when it
    // ends, and the next owner starts meanwhile.
    private static readonly TimeSpan InterruptWait = TimeSpan.FromSeconds(3);

    // The loop looks at its writers after every message; without messages, this often while there is something to write.
    private static readonly TimeSpan BusyWait = TimeSpan.FromMilliseconds(5);
    private static readonly TimeSpan IdleWait = TimeSpan.FromMilliseconds(100);

    private readonly ConsumerOptions _options = options.Value;

    // The writers of the partitions the instance holds now. Accessed only from the consume loop; Kafka rebalance
    // callbacks run inside Consume() on the same thread.
    private readonly Dictionary<int, PartitionWriter> _writers = [];

    private IConsumer<string, string> _consumer = null!; // these two are set before the loop
    private IAdminClient _admin = null!;
    private int _ownership;
    private long _committedAt;
    private long _lagRecordedAt;
    private Task<Dictionary<int, long>> _pausedEnds = Task.FromResult(new Dictionary<int, long>());

    // Consume blocks: the loop has a thread of its own and takes none from the pool.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Factory.StartNew(
        () => Run(stoppingToken), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Run(CancellationToken stoppingToken)
    {
        using var admin = _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = KafkaServers }).Build();
        using var consumer = _consumer = Build(NewBuilder());
        consumer.Subscribe(Topics.PaymentsCaptured);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (Consume() is { } message)
                    Add(message);

                if (time.GetElapsedTime(_committedAt).TotalMilliseconds >= _options.CommitIntervalMs)
                    CommitWritten();

                PauseOrResume();
                RecordLag();
            }
        }
        finally
        {
            // Shutdown, or the loop has failed: the partitions go as at a rebalance, with the batches being written. What is
            // not written is not committed and will be read again after restart.
            HandOver([.. _writers.Values]);
            ((Task)_pausedEnds).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
            consumer.Close(); // leave the group at once so the partitions are reassigned without waiting
        }
    }

    private string KafkaServers => configuration.GetConnectionString("Kafka")
        ?? throw new InvalidOperationException("Connection string 'Kafka' is not configured.");

    /// <summary>For tests: a consumer that Kafka or the network lets down.</summary>
    protected virtual IConsumer<string, string> Build(ConsumerBuilder<string, string> builder) => builder.Build();

    /// <summary>For tests: a consumer that Kafka gives up sooner.</summary>
    protected virtual ConsumerConfig NewConfig() =>
        new()
        {
            BootstrapServers = KafkaServers,
            GroupId = _options.GroupId,
            EnableAutoCommit = false,                   // offsets are committed after the database write
            AutoOffsetReset = AutoOffsetReset.Earliest, // a new group starts from the beginning of the topic
            // How long the group coordinator may go without a heartbeat, and so how long the consumer waits for a
            // coordinator that went silent before it finds another. Default 45 s: when the network to the node of the
            // coordinator broke, the Ledger read nothing for 45 s (docs/kafka-failover.md). 10 s is enough to ride
            // out a short pause of the process; a longer one costs a rebalance, and the redelivered messages are
            // skipped by processed_payments. Heartbeats a third of it apart, as Kafka advises.
            SessionTimeoutMs = 10_000,
            HeartbeatIntervalMs = 3_000,
            // The next three are for the pauses (PauseOrResume). A pause drops what the client has read ahead of the
            // partition, so not much is read ahead, and the first messages after it come with the next fetch. That is
            // sent when the fetch before it is answered, and with nothing new in the other partitions Kafka holds the
            // answer back, for 500 ms by default. And a partition that was read ahead enough is not fetched again for
            // a second. With the defaults a backlog in one partition took seven times as long (docs/load-testing.md).
            QueuedMinMessages = _options.MaxUnwrittenPerPartition,
            FetchWaitMaxMs = 50,
            FetchQueueBackoffMs = 10,
        };

    private ConsumerBuilder<string, string> NewBuilder() =>
        new ConsumerBuilder<string, string>(NewConfig())
            .SetPartitionsAssignedHandler((_, partitions) => Assigned(partitions))
            .SetPartitionsRevokedHandler((_, partitions) => Revoked(partitions))
            .SetPartitionsLostHandler((_, partitions) => Lost(partitions))
            .SetErrorHandler((_, error) => PaymentsConsumerLog.KafkaError(logger, error.Reason));

    private void Assigned(List<TopicPartition> partitions)
    {
        _ownership++;

        foreach (var partition in partitions)
        {
            var writer = new PartitionWriter(partition, _ownership, _options, ledger, metrics, time, logger);
            _writers.Add(partition.Partition.Value, writer);
        }

        if (logger.IsEnabled(LogLevel.Information))
        {
            var partitionList = string.Join(", ", partitions.Select(p => p.Partition.Value));
            PaymentsConsumerLog.Assigned(logger, partitionList, _ownership);
        }
    }

    private void Revoked(List<TopicPartitionOffset> partitions)
    {
        if (logger.IsEnabled(LogLevel.Information))
        {
            var partitionList = string.Join(", ", partitions.Select(p => p.Partition.Value));
            PaymentsConsumerLog.Revoked(logger, partitionList);
        }

        HandOver(WritersOf(partitions));
    }

    /// <summary>
    /// The next owner starts when this returns. The batches being written have <see cref="ConsumerOptions.RevokeWaitMs"/> to
    /// finish and are committed with the rest. Then they are interrupted, and those that do not end at once are waited for
    /// <see cref="InterruptWait"/> more: 5 s in all by default. The commit comes on top of that and takes as long as Kafka
    /// does (<see cref="CommitWritten"/>). What is not written the next owner reads again, and processed_payments skips
    /// anything that was applied after all.
    /// </summary>
    private void HandOver(List<PartitionWriter> writers)
    {
        Stop(writers);

        // As a rule all of them are through when this ends, interrupted or not. Writers of partitions lost before are not
        // waited for: whoever has those partitions now did not wait either.
        Task.WhenAll(writers.Select(writer => writer.Completion))
            .WaitAsync(TimeSpan.FromMilliseconds(_options.RevokeWaitMs) + InterruptWait, time)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
        foreach (var writer in writers.Where(writer => !writer.Completion.IsCompleted))
            PaymentsConsumerLog.StillWriting(logger, writer.Partition.Partition.Value, writer.Ownership);

        CommitWritten();
        GiveUp(writers);
    }

    // Kafka has not heard from the consumer for the session timeout and takes no offsets from it any more: what was
    // written and not committed is read again too. The next owner may be at work already, so nobody waits for the batches
    // being written, now or at the next rebalance; they are interrupted after the same time.
    private void Lost(List<TopicPartitionOffset> partitions)
    {
        if (logger.IsEnabled(LogLevel.Warning))
        {
            var partitionList = string.Join(", ", partitions.Select(p => p.Partition.Value));
            PaymentsConsumerLog.Lost(logger, partitionList);
        }

        var writers = WritersOf(partitions);
        Stop(writers);
        GiveUp(writers);
    }

    private List<PartitionWriter> WritersOf(List<TopicPartitionOffset> partitions) =>
        [.. partitions.Select(partition => _writers.GetValueOrDefault(partition.Partition.Value)).OfType<PartitionWriter>()];

    private static void Stop(List<PartitionWriter> writers)
    {
        foreach (var writer in writers)
        {
            writer.Stop();

            // Whenever that is: nobody may be waiting for it any more.
            _ = writer.Completion.ContinueWith(
                static (_, writer) => ((PartitionWriter)writer!).Dispose(), writer,
                CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }

    private void GiveUp(List<PartitionWriter> writers)
    {
        foreach (var writer in writers)
        {
            _writers.Remove(writer.Partition.Partition.Value);

            // The client remembers the pause: a partition that came back would not be read.
            if (writer.Paused)
                _consumer.Resume([writer.Partition]);
        }

        metrics.PartitionsRevoked(writers.Select(writer => writer.Partition.Partition.Value));
    }

    private ConsumeResult<string, string>? Consume()
    {
        try
        {
            return _consumer.Consume(_writers.Values.Any(writer => writer.Unwritten > 0) ? BusyWait : IdleWait);
        }
        catch (ConsumeException e)
        {
            PaymentsConsumerLog.ConsumeFailed(logger, e, e.Error.Reason);
            return null;
        }
    }

    private void Add(ConsumeResult<string, string> message)
    {
        var writer = _writers[message.Partition.Value];
        var trace = MessageTrace.Read(message.Message.Headers);

        var (payment, reason, error) = Parse(message.Message.Value);
        if (payment is not null)
        {
            writer.Add(message.Offset, payment, trace);
            return;
        }

        // An event that cannot be booked must not block its partition, and must not vanish either: its payment is captured
        // in Payments.Api. The writer keeps it in rejected_events, and only then does the offset pass it.
        PaymentsConsumerLog.Rejected(logger, error, message.TopicPartitionOffset, reason);
        metrics.MalformedMessage();
        writer.Reject(message.Offset, new RejectedEvent(message.Topic, message.Partition.Value, message.Offset.Value,
            message.Message.Timestamp.UnixTimestampMs, reason,
            message.Message.Value is { } value ? Encoding.UTF8.GetBytes(value) : null), trace);
    }

    /// <summary>The payment of a message, or why there is none to book.</summary>
    private static (PaymentCaptured? Payment, string Reason, JsonException? Error) Parse(string? json)
    {
        if (json is null)
            return (null, "the message has no value", null);

        try
        {
            if (JsonSerializer.Deserialize(json, ContractsJson.Default.PaymentCaptured) is not { } payment)
                return (null, "the message is null", null);

            return PaymentCapturedValidator.Validate(payment) is { } reason ? (null, reason, null) : (payment, "", null);
        }
        catch (JsonException e)
        {
            return (null, "the message is not the JSON of a payment, or it has no fee", e);
        }
    }

    /// <summary>
    /// Commits the offsets of the batches written since the last commit, of all the partitions at once. The loop waits for
    /// Kafka to answer, however long it takes: without a coordinator of the group that is until there is one again.
    /// Nothing is read meanwhile, but the writers write on what they have. A commit left in the background would gain
    /// little, for the partitions are lost after the session timeout anyway.
    /// </summary>
    private void CommitWritten()
    {
        // Only the writers of the current assignments are here: see PartitionWriter.
        var offsets = new List<TopicPartitionOffset>(_writers.Count);
        foreach (var writer in _writers.Values)
        {
            // It does not end while the partition is here. If it did, the partition would stand still and nobody would
            // know: better to stop the service with the error.
            if (writer.Completion.IsFaulted)
                writer.Completion.GetAwaiter().GetResult();

            var position = writer.Position;
            if (position != writer.Committed)
                offsets.Add(new TopicPartitionOffset(writer.Partition, position));
        }

        if (offsets.Count > 0)
            Commit(offsets);

        // Also when there was nothing to commit: the loop comes back after the interval and not after the next message.
        _committedAt = time.GetTimestamp();
    }

    private void Commit(List<TopicPartitionOffset> offsets)
    {
        try
        {
            _consumer.Commit(offsets);
            foreach (var offset in offsets)
                _writers[offset.Partition.Value].Committed = offset.Offset;
        }
        catch (KafkaException e)
        {
            // The payments are in the ledger, and their offsets go with the next commit. If there is none, the payments
            // are read again after the next start or rebalance, and skipped.
            PaymentsConsumerLog.CommitFailed(logger, e, offsets.Count);
        }
    }

    private void PauseOrResume()
    {
        var limit = _options.UnwrittenLimit(_writers.Count);

        foreach (var writer in _writers.Values)
        {
            // Resumed halfway and not at once: a pause drops what the client has read ahead of the partition.
            if (!writer.Paused && writer.Unwritten >= limit)
            {
                _consumer.Pause([writer.Partition]);
                writer.Paused = true;
            }
            else if (writer.Paused && writer.Unwritten <= limit / 2)
            {
                _consumer.Resume([writer.Partition]);
                writer.Paused = false;
            }
        }
    }

    /// <summary>
    /// Reports the lag of every assigned partition: its messages that are not in the ledger yet. They run from the first
    /// unwritten one, or from the read position when nothing has come yet, to the end of the partition. The consumer
    /// knows both ends from its fetch responses, so this asks the broker nothing, except for the paused partitions:
    /// they are not fetched, and their end stands still in the consumer just when the lag grows.
    /// </summary>
    private void RecordLag()
    {
        if (time.GetElapsedTime(_lagRecordedAt) < LagInterval)
            return;

        _lagRecordedAt = time.GetTimestamp();

        foreach (var writer in _writers.Values)
        {
            var partition = writer.Partition.Partition.Value;
            var end = _consumer.GetWatermarkOffsets(writer.Partition).High;
            if (writer.Paused && _pausedEnds.IsCompletedSuccessfully && _pausedEnds.Result.TryGetValue(partition, out var asked))
                end = Math.Max(end, asked);

            var firstUnwritten = writer.Position.IsSpecial ? _consumer.Position(writer.Partition) : writer.Position;

            // Nothing fetched from the partition since it was assigned: its end and position are not known yet.
            if (end.IsSpecial || firstUnwritten.IsSpecial)
                continue;

            metrics.ConsumerLag(partition, Math.Max(0, end.Value - firstUnwritten.Value), writer.Unwritten);
        }

        // For the next second: the loop does not wait for the answer.
        var paused = _writers.Values.Where(writer => writer.Paused).Select(writer => writer.Partition).ToList();
        if (paused.Count > 0 && _pausedEnds.IsCompleted)
            _pausedEnds = QueryEndsAsync(paused);
    }

    private async Task<Dictionary<int, long>> QueryEndsAsync(List<TopicPartition> partitions)
    {
        try
        {
            return await AskEndsAsync(partitions);
        }
        catch (KafkaException)
        {
            // Kafka does not answer: the lag stays what it was known to be.
        }
        catch (Exception e)
        {
            // Whatever it is, the payments are read on: only a metric is out of date.
            PaymentsConsumerLog.EndsUnknown(logger, e, partitions.Count);
        }

        return [];
    }

    /// <summary>
    /// The ends of the partitions, from Kafka. Asked through a client of its own: the consumer belongs to the loop, and its
    /// documentation does not say that another thread may use it meanwhile. Virtual for tests: an answer that is late or
    /// does not come.
    /// </summary>
    protected virtual async Task<Dictionary<int, long>> AskEndsAsync(IReadOnlyCollection<TopicPartition> partitions)
    {
        IEnumerable<ListOffsetsResultInfo> ends;
        try
        {
            var result = await _admin.ListOffsetsAsync(
                partitions.Select(partition => new TopicPartitionOffsetSpec { TopicPartition = partition, OffsetSpec = OffsetSpec.Latest() }),
                new ListOffsetsOptions { RequestTimeout = LagInterval }); // the shutdown waits for it
            ends = result.ResultInfos;
        }
        catch (ListOffsetsException e)
        {
            // Not of all the partitions: one may have no leader now.
            ends = e.Result.ResultInfos.Where(end => !end.TopicPartitionOffsetError.Error.IsError);
        }

        return ends.ToDictionary(
            end => end.TopicPartitionOffsetError.Partition.Value, end => end.TopicPartitionOffsetError.Offset.Value);
    }
}

internal static partial class PaymentsConsumerLog
{
    [LoggerMessage(EventId = 1008, Level = LogLevel.Information, Message = "Assigned partitions: {Partitions} (ownership {Ownership})")]
    internal static partial void Assigned(ILogger logger, string partitions, int ownership);

    [LoggerMessage(EventId = 1009, Level = LogLevel.Information, Message = "Revoked partitions: {Partitions}")]
    internal static partial void Revoked(ILogger logger, string partitions);

    [LoggerMessage(EventId = 1010, Level = LogLevel.Warning, Message = "Kafka error: {Reason}")]
    internal static partial void KafkaError(ILogger logger, string reason);

    [LoggerMessage(EventId = 1011, Level = LogLevel.Error, Message = "Kafka consume failed: {Reason}")]
    internal static partial void ConsumeFailed(ILogger logger, Exception? exception, string reason);

    [LoggerMessage(EventId = 1012, Level = LogLevel.Error, Message = "Rejected the event at {Offset}, it is kept in rejected_events: {Reason}")]
    internal static partial void Rejected(ILogger logger, Exception? exception, TopicPartitionOffset offset, string reason);

    [LoggerMessage(EventId = 1016, Level = LogLevel.Warning, Message = "Failed to commit the offsets of {Partitions} partitions whose payments are written, retrying")]
    internal static partial void CommitFailed(ILogger logger, Exception? exception, int partitions);

    [LoggerMessage(EventId = 1017, Level = LogLevel.Warning, Message = "Lost partitions: {Partitions}. Kafka has not heard from the consumer for too long")]
    internal static partial void Lost(ILogger logger, string partitions);

    [LoggerMessage(EventId = 1014, Level = LogLevel.Warning, Message = "The last write of partition {Partition} has not ended although it was interrupted (ownership {Ownership}): the next owner starts meanwhile")]
    internal static partial void StillWriting(ILogger logger, int partition, int ownership);

    [LoggerMessage(EventId = 1018, Level = LogLevel.Warning, Message = "Failed to ask Kafka for the ends of {Partitions} paused partitions, their lag is out of date")]
    internal static partial void EndsUnknown(ILogger logger, Exception? exception, int partitions);
}
