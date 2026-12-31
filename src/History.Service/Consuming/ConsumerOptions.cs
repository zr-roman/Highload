namespace History.Service.Consuming;

/// <summary>How <see cref="HistoryConsumer"/> reads the payments and gathers the batches of the history: the section Consumer.</summary>
public sealed class ConsumerOptions
{
    public static readonly TimeSpan LongestBatchDelay = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan ShortestRetryDelay = TimeSpan.FromMilliseconds(100);
    public static readonly TimeSpan LongestRetryDelay = TimeSpan.FromMinutes(1);

    public string GroupId { get; set; } = "history";

    /// <summary>The most documents in one BulkWrite.</summary>
    public int BatchSize { get; set; } = 500;

    /// <summary>
    /// The longest a document waits for its batch to fill. Not 0, unlike in the ledger: the consumer looks at the time
    /// after every message, so with 0 each message would be a BulkWrite of its own. For that there is BatchSize = 1.
    /// </summary>
    public int MaxBatchDelayMs { get; set; } = 50;

    /// <summary>
    /// The pause before a batch that failed to write is tried again. Too short, and a MongoDB that refuses writes at once
    /// gets them in a hot loop; too long, and the history stands still after MongoDB is back.
    /// </summary>
    public int RetryDelayMs { get; set; } = 1000;

    public bool IsValid =>
        !string.IsNullOrWhiteSpace(GroupId)
        && BatchSize > 0
        && MaxBatchDelayMs > 0 && MaxBatchDelayMs <= LongestBatchDelay.TotalMilliseconds
        && RetryDelayMs >= ShortestRetryDelay.TotalMilliseconds && RetryDelayMs <= LongestRetryDelay.TotalMilliseconds;

    public static string Rules { get; } =
        $"Consumer: GroupId must not be empty, BatchSize must be positive, " +
        $"MaxBatchDelayMs from 1 to {LongestBatchDelay.TotalMilliseconds}, " +
        $"RetryDelayMs from {ShortestRetryDelay.TotalMilliseconds} to {LongestRetryDelay.TotalMilliseconds}";
}
