namespace Matrix.Tests;

/// <summary>Repeats with round numbers, so that every test names only what it is about.</summary>
internal static class Samples
{
    public static readonly DateTimeOffset LoadFinished = new(2026, 12, 22, 12, 0, 0, TimeSpan.Zero);

    public static readonly QueueWait EmptyQueue = new(LoadFinished.AddSeconds(40), new QueueState(0, 0));

    public static readonly StandSettings Settings = new(
        PaymentsDatabase: "Host=localhost;Database=payments", LedgerDatabase: "Host=localhost;Database=ledger", Kafka: "localhost:9092",
        Redis: "localhost:6379", LedgerGroup: "ledger", TokensPerSecond: 200, Burst: 400, StaleAfter: TimeSpan.FromSeconds(30));

    public static readonly StandInfo Stand = new(
        Commit: "abc1234", UncommittedChanges: false, K6Version: "k6 v1", DockerPriority: "Normal", Laptop: "laptop", Postgres: "PostgreSQL 15",
        Containers: []);

    /// <summary>The payments of a repeat, <paramref name="made"/> of them or as many as have an outcome.</summary>
    public static PaymentOutcomes Outcomes(long captured = 0, long declined = 0, long voided = 0, long inProgress = 0, long? made = null) =>
        new(Made: made ?? captured + declined + voided + inProgress, MadeHot: 0, captured, voided, VoidedHot: 0, declined, inProgress, Recovered: 0);

    /// <summary>100 s of load that took Postgres so many seconds of processor and so many commits, after an idle stand that took none.</summary>
    public static PaymentCost Cost(double postgresSeconds, long finalPayments, long commits = 0) => new(
        Background: Window(100, commits: 0, (PaymentCost.Postgres, 0)),
        Load: Window(100, commits, (PaymentCost.Postgres, postgresSeconds)),
        BusyShare: 0.5,
        finalPayments);

    public static CostWindow Window(double seconds, long commits, params (string Process, double Seconds)[] processes) => new(
        TimeSpan.FromSeconds(seconds),
        new ProcessorUsage(TimeSpan.FromSeconds(seconds), processes.ToDictionary(process => process.Process, process => process.Seconds), Busy: 0.5),
        CommitsLength: TimeSpan.FromSeconds(seconds),
        PaymentsCommits: commits,
        LedgerCommits: 0);

    public static RunResult Repeat(MatrixRun run, int repeat, PaymentOutcomes outcomes, PaymentCost cost, QueueWait? queue = null, bool? invariants = true,
        double maxForeignCores = RepeatFlaw.DefaultMaxForeignCores,
        StatementSizes? inserts = null, StatementSizes? captures = null, LedgerDelay? delay = null,
        double p99 = 10, long dropped = 0, LedgerLosses? losses = null, long otherRateLimited = 0, params string[] crossed) => new(
        run,
        run.Label(repeat),
        DurationSeconds: 100,
        new K6Result(
            Started: LoadFinished.AddSeconds(-100), Finished: LoadFinished, P50Other: 5, P99Other: p99, P99Hot: 0, P99Hot201: 0, HotRequests: 0, HotRateLimited: 0,
            HotFailed: 0, Hot202: 0, OtherRequests: outcomes.Made + otherRateLimited, Other202: 0, OtherRateLimited: otherRateLimited, Dropped: dropped, CrossedThresholds: crossed),
        new BacklogSummary(OutboxMaxAgeSeconds: 0, LagMax: new long[8], Messages: new long[8], CaughtUpSeconds: 1, LongestGapSeconds: 1, PeakWrite: new double[8], PeakWriteTotal: 0),
        LimiterOutages: 0,
        invariants is { } ok ? new LedgerCheck(ok, Payments: outcomes.Captured, Took: TimeSpan.FromSeconds(1)) : null,
        LedgerMembers: null,
        HotShare: 1,
        new StaleSearchPlan(Milliseconds: 1, Scan: "Index Scan", Pages: 1),
        outcomes,
        inserts ?? new StatementSizes(Statements: outcomes.Made, Payments: outcomes.Made, P95: 1),
        captures ?? new StatementSizes(Statements: outcomes.Captured, Payments: outcomes.Captured, P95: 1),
        delay,
        losses ?? LedgerLosses.None,
        queue ?? EmptyQueue,
        Antifraud: null,
        AntifraudCores: null,
        cost,
        maxForeignCores);
}
