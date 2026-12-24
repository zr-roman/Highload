namespace Payments.Api.Payments;

/// <summary>
/// Group insert of new payments (stage 7): the requests that come within a window are written by one statement, one
/// commit for all of them instead of one each.
/// </summary>
public sealed class InsertBatchingOptions
{
    public static readonly TimeSpan MaxWindow = TimeSpan.FromMilliseconds(50);

    /// <summary>Off: every request inserts its payment itself, as before stage 7.</summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// How long the first payment of a batch waits for others; it is added to the latency of a payment. Zero: no wait,
    /// a batch is what has gathered while the one before it was being written.
    /// </summary>
    public TimeSpan Window { get; set; } = TimeSpan.FromMilliseconds(2);

    /// <summary>At most so many payments in a statement. As many waiting already: no wait for the window.</summary>
    public int MaxBatchSize { get; set; } = 100;

    /// <summary>
    /// At most so many payments waiting. Above it a request gets 503 at once: with the database slower than the load,
    /// a longer queue would only keep clients waiting for payments they have given up on.
    /// </summary>
    public int QueueCapacity { get; set; } = 1000;

    public bool IsValid => Window >= TimeSpan.Zero && Window <= MaxWindow && MaxBatchSize > 0 && QueueCapacity >= MaxBatchSize;
}
