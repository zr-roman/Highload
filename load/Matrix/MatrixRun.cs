using System.Text.Json;

namespace Matrix;

/// <summary>
/// One load of the stage 3 matrix: payments per second, the hot merchant's share of them and whether the merchant
/// rate limit is on. A share of 0 is the baseline: the hot merchant gets nothing and the other merchants split
/// everything equally, as they split the rest in the runs with a hot merchant.
/// Outcome other than Mix: every payment of the run ends that way (--outcomes).
/// </summary>
public sealed record MatrixRun(int Id, int Rate, double HotShare, bool Limiter, RunOutcome Outcome = RunOutcome.Mix)
{
    public static readonly IReadOnlyList<MatrixRun> All =
    [
        new(1, Rate: 1000, HotShare: 0, Limiter: true),
        new(2, Rate: 1000, HotShare: 0.5, Limiter: true),
        new(3, Rate: 1000, HotShare: 0.9, Limiter: true),
        new(4, Rate: 1500, HotShare: 0, Limiter: true),
        new(5, Rate: 1500, HotShare: 0.9, Limiter: true),
        // Without the limit all payments of the hot merchant reach its partition of payments.captured.
        new(6, Rate: 1500, HotShare: 0.9, Limiter: false),
    ];

    public bool HasHotMerchant => HotShare > 0;

    /// <summary>A step of --rates: no hot merchant and the limiter on, as in runs 1 and 4. Its id is its rate.</summary>
    public static MatrixRun Step(int rate) => new(rate, rate, HotShare: 0, Limiter: true);

    /// <summary>What the tables and the files call the run: 3, 1250, 1000-declined.</summary>
    public string Name => $"{Id}{LogSuffix}";

    /// <summary>The logs of the processes started for the outcome have it in their names: the next start must not overwrite them.</summary>
    public string LogSuffix => Outcome == RunOutcome.Mix ? "" : $"-{Outcome.ToString().ToLowerInvariant()}";

    /// <summary>The run and the letter of the repeat: 3a, 1000-declined-a.</summary>
    public string Label(int repeat) => $"{Name}{(Outcome == RunOutcome.Mix ? "" : "-")}{(char)('a' + repeat)}";
}

/// <summary>
/// How the payments of a run end. Mix is the stand as it is: the bank declines its default 2 %, the fake antifraud allows
/// everything. In the others every payment ends the same way. The processor time of a mixed run belongs to processes,
/// not to payments, and nothing in it tells a captured payment from a declined one: the price of an outcome can only
/// be measured in a run that has no other.
/// </summary>
public enum RunOutcome
{
    Mix,
    Captured,
    Declined,
    Voided,
}

/// <summary>
/// What one repeat of a run measured. The label is the run and the repeat: 3a, 3b. Ledger is null if /invariants did not answer.
/// LedgerMembers are the partitions of each instance of Ledger when the repeat began; null if Kafka did not tell.
/// HotShare is the share of HOT updates of payments in the repeat, null if there were none; StaleSearch is the search
/// of PaymentRecovery after it (PaymentsTable). Outcomes are the payments of the repeat from the database, once recovery
/// has finished them; Queue is how the wait for that ended. Inserts and Captures are how many payments one INSERT and
/// one transition to 'captured' wrote. Delay is how long the captured ones took to reach the ledger, null if there were
/// none; Losses are the payments that did not reach it. Antifraud is what the logs of
/// Payments.Api tell of its checks, and AntifraudCores the processor of its container, both with --antifraud alone.
/// Cost is the processor time and the commits of the repeat, for the price of a payment.
/// MaxForeignCores is what the processes outside the stand may use before the repeat is invalid (--max-foreign-cores).
/// </summary>
public sealed record RunResult(
    MatrixRun Run,
    string Label,
    int DurationSeconds,
    K6Result K6,
    BacklogSummary Backlog,
    int LimiterOutages,
    LedgerCheck? Ledger,
    IReadOnlyList<IReadOnlyList<int>>? LedgerMembers,
    double? HotShare,
    StaleSearchPlan StaleSearch,
    PaymentOutcomes Outcomes,
    StatementSizes Inserts,
    StatementSizes Captures,
    LedgerDelay? Delay,
    LedgerLosses Losses,
    QueueWait Queue,
    AntifraudEvents? Antifraud,
    double? AntifraudCores,
    PaymentCost Cost,
    double MaxForeignCores)
{
    /// <summary>The most planned payments that may not reach the stand, in percent: the threshold of dropped_iterations in payments.js.</summary>
    public const int MaxLostLoadPercent = 1;

    /// <summary>Why the repeat is out of the medians; empty if it is in them.</summary>
    public IReadOnlyList<RepeatFlaw> Flaws { get; } =
    [
        .. RepeatFlaw.Of(Run.Outcome, Outcomes, Queue, Cost, MaxForeignCores),
        .. RepeatFlaw.OfLedger(Ledger) is { } broken ? [broken] : Array.Empty<RepeatFlaw>(),
        .. RepeatFlaw.OfLosses(Losses, Outcomes, Queue),
    ];

    /// <summary>The measurement can be trusted and the books are right: the repeat is in the medians.</summary>
    public bool Valid => Flaws.Count == 0;

    /// <summary>The share of the planned payments that k6 did not send.</summary>
    public double DroppedShare => (double)K6.Dropped / ((long)Run.Rate * DurationSeconds);

    /// <summary>
    /// The stand got the load of the run. If not, the repeat stays in the medians as a result of an overload, but the rate
    /// is not sustained, and the percentiles are too low: the answers to the payments not sent are missing from them.
    /// A 429 to another merchant than the hot one counts as a payment not sent: the limiter refused it before any work, and
    /// these merchants are far below the limit, so k6, for which a 429 is no failure, would not notice. The 429 of the hot
    /// merchant are what the limiter is for.
    /// </summary>
    public bool LoadDelivered => (K6.Dropped + K6.OtherRateLimited) * 100 <= (long)Run.Rate * DurationSeconds * MaxLostLoadPercent;

    /// <summary>The thresholds of latency and errors held.</summary>
    public bool PerformancePassed => K6.CrossedPerformance.Count == 0;

    /// <summary>The repeat confirms that the stand sustains the rate of the run.</summary>
    public bool Passed => Valid && LoadDelivered && PerformancePassed;

    /// <summary>When after the load the queue of recovery was empty; null: not within the wait.</summary>
    public double? QueueEmptySeconds => Queue.EmptyAt is { } empty ? Math.Max(0, (empty - K6.Finished).TotalSeconds) : null;

    /// <summary>
    /// Requests a second k6 really sent, against the planned <see cref="MatrixRun.Rate"/>. Divided by the length of the
    /// load and not by the time k6 ran: the answers that come after the end are to requests sent before it.
    /// </summary>
    public double SentPerSecond => (double)(K6.HotRequests + K6.OtherRequests) / DurationSeconds;

    /// <summary>Payments a second that reached a final status, by the database: a 202 is not a result yet.</summary>
    public double FinalPerSecond => (double)Outcomes.Final / DurationSeconds;

    /// <summary>Payments of the hot merchant the service took, 201 and 202: all its requests but 429 and failures.</summary>
    public long HotAccepted => K6.HotRequests - K6.HotRateLimited - K6.HotFailed;

    /// <summary>
    /// How many more payments the hot merchant got than its token bucket lets through in the run: the burst at the start
    /// plus the rate for every second. Above zero, the limiter let payments through without counting them.
    /// </summary>
    public long OverLimit(StandSettings settings) =>
        Math.Max(0, HotAccepted - ((long)settings.HotTokensPerSecond * DurationSeconds + settings.HotBurst));

    /// <summary>The partition of the hot merchant: the one that got the most messages. Null if the run has no hot merchant.</summary>
    public int? HotPartition => Run.HasHotMerchant ? Array.IndexOf(Backlog.Messages, Backlog.Messages.Max()) : null;

    public long? HotPartitionLagMax => HotPartition is { } partition ? Backlog.LagMax[partition] : null;

    public long OtherPartitionsLagMax => Backlog.LagMax.Where((_, partition) => partition != HotPartition).Max();

    public double? HotPartitionMessagesPerSecond => HotPartition is { } partition ? (double)Backlog.Messages[partition] / DurationSeconds : null;

    public double OtherPartitionsMessagesPerSecond => Backlog.Messages.Where((_, partition) => partition != HotPartition).Average() / DurationSeconds;

    /// <summary>The fastest the ledger wrote the hot partition (BacklogSummary.PeakWrite). Null if the run has no hot merchant.</summary>
    public double? HotPartitionPeakWrite => HotPartition is { } partition ? Backlog.PeakWrite[partition] : null;

    /// <summary>Messages a second that came to the partitions of one instance of Ledger.</summary>
    public double MessagesPerSecond(IEnumerable<int> partitions) => (double)partitions.Sum(partition => Backlog.Messages[partition]) / DurationSeconds;
}

/// <summary>The answer of /invariants of the ledger: whether they hold, how many payments the ledger has, how long it took.</summary>
public sealed record LedgerCheck(bool Ok, long Payments, TimeSpan Took)
{
    public static LedgerCheck Read(string json, TimeSpan took)
    {
        using var answer = JsonDocument.Parse(json);
        return new LedgerCheck(answer.RootElement.GetProperty("ok").GetBoolean(), answer.RootElement.GetProperty("payments").GetInt64(), took);
    }
}
