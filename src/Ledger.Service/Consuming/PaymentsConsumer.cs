using Confluent.Kafka;
using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Text.Json;

namespace Ledger.Service.Consuming;

public sealed class ConsumerOptions
{
    public string GroupId { get; set; } = "ledger";
    public int BatchSize { get; set; } = 500;
    public int MaxBatchDelayMs { get; set; } = 20;
}

/// <summary>
/// Reads payments.captured and applies it to the ledger in batches, one batch per partition.
/// Kafka gives each partition to exactly one consumer of the group, so every partition, together with
/// its sub-accounts of merchants, clearing and fees, has a single writer: there are no lock queues
/// on hot rows (experiments 4 and 5). Run a second instance and Kafka splits the partitions between them.
/// One loop writes all the partitions of an instance in turn: a partition that lags holds up the others of the
/// instance (load tests, stage 3, step 7).
/// </summary>
public sealed class PaymentsConsumer(
    IConfiguration configuration,
    IOptions<ConsumerOptions> options,
    LedgerWriter writer,
    LedgerMetrics metrics,
    ILogger<PaymentsConsumer> logger) : BackgroundService
{
    // How often the consume loop reports the lag of its partitions; metrics are exported far less often anyway.
    private static readonly TimeSpan LagInterval = TimeSpan.FromSeconds(1);

    // Accessed only from the consume loop; Kafka rebalance callbacks run inside Consume() on the same thread.
    private readonly Dictionary<int, PartitionBatch> _batches = new();
    private long _lagRecordedAt;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield(); // do not hold up host startup with the consume loop

        var settings = options.Value;
        using var consumer = BuildConsumer(settings);
        consumer.Subscribe(Topics.PaymentsCaptured);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                // Consume blocks this thread for at most a few milliseconds. That is fine for one consumer
                // per process; with many consumers a dedicated thread per consumer would be the next step.
                var result = Consume(consumer);
                if (result is not null)
                    Add(result);

                await FlushDueBatchesAsync(consumer, settings, stoppingToken);
                RecordLag(consumer);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Shutdown. Unwritten batches are not committed and will be read again after restart.
        }
        finally
        {
            consumer.Close(); // leave the group at once so the partitions are reassigned without waiting
        }
    }

    private IConsumer<string, string> BuildConsumer(ConsumerOptions settings)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = configuration.GetConnectionString("Kafka")
                ?? throw new InvalidOperationException("Connection string 'Kafka' is not configured."),
            GroupId = settings.GroupId,
            EnableAutoCommit = false,                   // offsets are committed after the database write
            AutoOffsetReset = AutoOffsetReset.Earliest, // a new group starts from the beginning of the topic
            // How long the group coordinator may go without a heartbeat, and so how long the consumer waits for a
            // coordinator that went silent before it finds another. Default 45 s: when the network to the node of the
            // coordinator broke, the Ledger read nothing for 45 s (docs/kafka-failover.md). 10 s is enough to ride
            // out a short pause of the process; a longer one costs a rebalance, and the redelivered messages are
            // skipped by processed_payments. Heartbeats a third of it apart, as Kafka advises.
            SessionTimeoutMs = 10_000,
            HeartbeatIntervalMs = 3_000,
        };

        return new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                if (logger.IsEnabled(LogLevel.Information))
                {
                    var partitionList = string.Join(", ", partitions.Select(p => p.Partition.Value));
                    PaymentsConsumerLog.Assigned(logger,
                        partitionList);
                }
            })
            .SetPartitionsRevokedHandler((_, partitions) =>
            {
                // Unwritten batches of revoked partitions are dropped: their offsets were not committed,
                // so the next owner reads these messages again, and processed_payments skips anything
                // that was already applied.
                foreach (var partition in partitions)
                    _batches.Remove(partition.Partition.Value);
                metrics.PartitionsRevoked(partitions.Select(p => p.Partition.Value));

                if (logger.IsEnabled(LogLevel.Information))
                {
                    var partitionList = string.Join(", ", partitions.Select(p => p.Partition.Value));
                    PaymentsConsumerLog.Revoked(logger,
                        partitionList);
                }
            })
            .SetErrorHandler((_, error) => PaymentsConsumerLog.KafkaError(logger, error.Reason))
            .Build();
    }

    private ConsumeResult<string, string>? Consume(IConsumer<string, string> consumer)
    {
        try
        {
            // Short wait while batches are pending, so their MaxBatchDelay is respected.
            return consumer.Consume(TimeSpan.FromMilliseconds(_batches.Count == 0 ? 100 : 5));
        }
        catch (ConsumeException e)
        {
            PaymentsConsumerLog.ConsumeFailed(logger, e, e.Error.Reason);
            return null;
        }
    }

    private void Add(ConsumeResult<string, string> result)
    {
        var partition = result.Partition.Value;
        if (!_batches.TryGetValue(partition, out var batch))
            _batches[partition] = batch = new PartitionBatch(partition, result.Offset);

        batch.LastOffset = result.TopicPartitionOffset;
        try
        {
            var payment = result.Message.Value is { } json
                ? JsonSerializer.Deserialize(json, ContractsJson.Default.PaymentCaptured)
                : null;

            if (payment is null)
                throw new JsonException("Empty message");

            batch.Payments.Add(payment);
        }
        catch (JsonException e)
        {
            // A broken message must not block its partition: it is logged and skipped, and its offset is
            // committed with the rest of the batch. A real system would also send it to a dead-letter topic.
            PaymentsConsumerLog.Malformed(logger, e, result.TopicPartitionOffset);
            metrics.MalformedMessage();
        }
    }

    private async Task FlushDueBatchesAsync(IConsumer<string, string> consumer, ConsumerOptions settings, CancellationToken cancellationToken)
    {
        if (_batches.Count == 0)
            return;

        var maxDelay = TimeSpan.FromMilliseconds(settings.MaxBatchDelayMs);

        foreach (var batch in _batches.Values.ToList())
        {
            if (batch.Payments.Count < settings.BatchSize && batch.Age < maxDelay)
                continue;

            if (await TryFlushAsync(consumer, batch, cancellationToken))
                _batches.Remove(batch.Partition);
        }
    }

    private async Task<bool> TryFlushAsync(
        IConsumer<string, string> consumer, PartitionBatch batch, CancellationToken cancellationToken)
    {
        try
        {
            var started = Stopwatch.GetTimestamp();
            var applied = batch.Payments.Count == 0
                ? 0
                : await writer.WriteBatchAsync(batch.Partition, batch.Payments, cancellationToken);

            // How long the payments took to get here. A batch with repeats in it is left out: the ledger does not say
            // which payments were repeats, and the delay of a repeat is its age, not its way to the ledger. Repeats come
            // only after a failure, so under normal load every payment is counted.
            if (applied == batch.Payments.Count)
                metrics.PaymentsWritten(batch.Partition, batch.Payments, DateTimeOffset.UtcNow);

            // The offset is committed only after the batch is in the database. A crash in between means the
            // batch is read again, and processed_payments turns the repeat into a no-op: at-least-once delivery
            // plus idempotent processing gives an effectively-once result.
            var last = batch.LastOffset!;
            consumer.Commit([new TopicPartitionOffset(last.TopicPartition, last.Offset + 1)]);

            metrics.BatchWritten(batch.Partition, batch.Payments.Count, applied, Stopwatch.GetElapsedTime(started));
            return true;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            PaymentsConsumerLog.WriteFailed(logger, e,
                batch.Payments.Count, batch.Partition);

            await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken);
            return false;
        }
    }

    /// <summary>
    /// Reports the lag of every assigned partition: its messages that are not in the ledger yet. They run from the start
    /// of the pending batch, or from the read position when nothing is pending, to the end of the partition. The consumer
    /// knows both ends from its fetch responses, so this asks the broker nothing. Counted this way, the lag is what
    /// kafka-consumer-groups.sh shows from the committed offsets: a batch is committed right after it is written.
    /// </summary>
    private void RecordLag(IConsumer<string, string> consumer)
    {
        if (Stopwatch.GetElapsedTime(_lagRecordedAt) < LagInterval)
            return;

        _lagRecordedAt = Stopwatch.GetTimestamp();

        foreach (var partition in consumer.Assignment)
        {
            var end = consumer.GetWatermarkOffsets(partition).High;
            var firstUnwritten = _batches.TryGetValue(partition.Partition.Value, out var batch)
                ? batch.FirstOffset
                : consumer.Position(partition);

            // Nothing fetched from the partition since it was assigned: its end and position are not known yet.
            if (end.IsSpecial || firstUnwritten.IsSpecial)
                continue;

            metrics.ConsumerLag(partition.Partition.Value, Math.Max(0, end.Value - firstUnwritten.Value));
        }
    }

    private sealed class PartitionBatch(int partition, Offset firstOffset)
    {
        private readonly long _startedAt = Stopwatch.GetTimestamp();

        public int Partition { get; } = partition;
        public Offset FirstOffset { get; } = firstOffset;
        public List<PaymentCaptured> Payments { get; } = [];
        public TopicPartitionOffset? LastOffset { get; set; }
        public TimeSpan Age => Stopwatch.GetElapsedTime(_startedAt);
    }
}

internal static partial class PaymentsConsumerLog
{
    [LoggerMessage(EventId = 1008, Level = LogLevel.Information, Message = "Assigned partitions: {Partitions}")]
    internal static partial void Assigned(ILogger logger, string partitions);

    [LoggerMessage(EventId = 1009, Level = LogLevel.Information, Message = "Revoked partitions: {Partitions}")]
    internal static partial void Revoked(ILogger logger, string partitions);

    [LoggerMessage(EventId = 1010, Level = LogLevel.Warning, Message = "Kafka error: {Reason}")]
    internal static partial void KafkaError(ILogger logger, string reason);

    [LoggerMessage(EventId = 1011, Level = LogLevel.Error, Message = "Kafka consume failed: {Reason}")]
    internal static partial void ConsumeFailed(ILogger logger, Exception? exception, string reason);

    [LoggerMessage(EventId = 1012, Level = LogLevel.Error, Message = "Skipping malformed message at {Offset}")]
    internal static partial void Malformed(ILogger logger, Exception? exception, TopicPartitionOffset offset);

    [LoggerMessage(EventId = 1013, Level = LogLevel.Error, Message = "Failed to write a batch of {Count} payments for partition {Partition}, retrying")]
    internal static partial void WriteFailed(ILogger logger, Exception? exception, int count, int partition);
}
