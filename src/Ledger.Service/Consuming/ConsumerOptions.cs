using Contracts;

namespace Ledger.Service.Consuming;

/// <summary>How <see cref="PaymentsConsumer"/> reads payments.captured and gathers the batches of the ledger: the section Consumer.</summary>
public sealed class ConsumerOptions
{
    public static readonly TimeSpan LongestDelay = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan LongestRevokeWait = TimeSpan.FromSeconds(10);

    public string GroupId { get; set; } = "ledger";

    /// <summary>At most so many payments in a batch, one statement and one commit in the database of the ledger.</summary>
    public int BatchSize { get; set; } = 500;

    /// <summary>
    /// How long the first payment of a batch waits for others; it is added to the time a payment takes to reach the
    /// ledger. As many waiting already: no wait.
    /// </summary>
    public int MaxBatchDelayMs { get; set; } = 20;

    /// <summary>
    /// The offsets of the batches written meanwhile are committed to Kafka this often, those of all the partitions in one
    /// request. After a crash the payments of the last interval are read again, and processed_payments skips them.
    /// </summary>
    public int CommitIntervalMs { get; set; } = 50;

    /// <summary>
    /// At most so many messages of a partition read from Kafka and not written yet. A partition that reaches the limit
    /// is paused until its writer is halfway through them. Messages and not bytes: one takes a few hundred. The Kafka
    /// client reads ahead besides, up to 64 MB for the instance (queued.max.messages.kbytes).
    /// </summary>
    public int MaxUnwrittenPerPartition { get; set; } = 10_000;

    /// <summary>
    /// The same for the whole instance. The partitions it holds share it equally: one that lags cannot take the share
    /// of the others. At least a message for each partition of the topic, or the limit could not be kept.
    /// </summary>
    public int MaxUnwritten { get; set; } = 40_000;

    /// <summary>
    /// How long a partition that goes to another owner waits for the batch it is writing, and the service that stops for
    /// all of them. In time, the batch is committed, and the next owner goes on after it. If not, the statement is
    /// interrupted, and the next owner reads the batch again. This is not the longest a rebalance may take: a database that
    /// does not answer the interruption is waited for 3 s more, and Kafka for as long as it takes to commit. The whole group reads nothing new meanwhile, so not long; a
    /// batch takes milliseconds.
    /// </summary>
    public int RevokeWaitMs { get; set; } = 2_000;

    public bool IsValid =>
        !string.IsNullOrWhiteSpace(GroupId)
        && BatchSize > 0
        && MaxBatchDelayMs >= 0 && MaxBatchDelayMs <= LongestDelay.TotalMilliseconds
        && CommitIntervalMs > 0 && CommitIntervalMs <= LongestDelay.TotalMilliseconds
        && MaxUnwrittenPerPartition >= BatchSize
        && MaxUnwritten >= MaxUnwrittenPerPartition && MaxUnwritten >= Topics.PaymentsCapturedPartitions
        && RevokeWaitMs >= 0 && RevokeWaitMs <= LongestRevokeWait.TotalMilliseconds;

    public static string Rules { get; } =
        $"Consumer: GroupId must not be empty, BatchSize must be positive, MaxBatchDelayMs from 0 and CommitIntervalMs from 1 " +
        $"to {LongestDelay.TotalMilliseconds}, MaxUnwrittenPerPartition not less than BatchSize, " +
        $"MaxUnwritten not less than MaxUnwrittenPerPartition and {Topics.PaymentsCapturedPartitions}, the partitions of the topic, " +
        $"RevokeWaitMs from 0 to {LongestRevokeWait.TotalMilliseconds}";

    /// <summary>The limit of one partition while the instance holds <paramref name="partitions"/> of them.</summary>
    public int UnwrittenLimit(int partitions) => Math.Max(1, Math.Min(MaxUnwrittenPerPartition, MaxUnwritten / Math.Max(1, partitions)));
}
