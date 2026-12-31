namespace Matrix.Tests;

/// <summary>Which repeats count: the queue of recovery was empty in time, a pure run is pure, the laptop was quiet and the ledger is right.</summary>
public class RepeatFlawTests
{
    private static readonly QueueWait NotEmpty = new(null, new QueueState(1200, 7));
    private static readonly PaymentCost Quiet = Busy(chrome: 0);

    [Fact]
    public void Mixed_Run_With_An_Empty_Queue_Is_Valid() =>
        Assert.Empty(FlawsOf(RunOutcome.Mix, Samples.Outcomes(captured: 98, declined: 2), Samples.EmptyQueue, Quiet));

    [Fact]
    public void Queue_Not_Empty_In_Time_Makes_Even_A_Mixed_Run_Invalid()
    {
        var flaw = Assert.Single(FlawsOf(RunOutcome.Mix, Samples.Outcomes(captured: 98_800, inProgress: 1200), NotEmpty, Quiet));

        Assert.Contains("did not empty within 5 min", flaw.Log, StringComparison.Ordinal);
        Assert.Contains("осталось 1 200, из них на ручном разборе — 7", flaw.Report, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(RunOutcome.Captured)]
    [InlineData(RunOutcome.Declined)]
    [InlineData(RunOutcome.Voided)]
    public void Pure_Run_Needs_99_Percent_Of_The_Outcome_It_Is_Named_For(RunOutcome wanted)
    {
        Assert.Empty(FlawsOf(wanted, Pure(wanted, reached: 9900, other: 100), Samples.EmptyQueue, Quiet));
        Assert.Single(FlawsOf(wanted, Pure(wanted, reached: 9899, other: 101), Samples.EmptyQueue, Quiet));
    }

    [Fact]
    public void Share_Of_A_Pure_Run_Is_Of_All_Payments_Made_Not_Of_The_Final_Ones()
    {
        // Every final payment is declined, but 5 % of those made have no final status.
        var flaws = FlawsOf(RunOutcome.Declined, Samples.Outcomes(declined: 9500, inProgress: 500), Samples.EmptyQueue, Quiet);

        Assert.Contains(flaws, flaw => flaw.Log.Contains("9500 of 10000 payments are declined", StringComparison.Ordinal));
        Assert.Contains(flaws, flaw => flaw.Report.Contains("`declined` — 9 500 из 10 000 созданных платежей", StringComparison.Ordinal));
    }

    [Fact]
    public void Run_Without_Payments_Is_Invalid_And_Says_It_Once()
    {
        foreach (var wanted in Enum.GetValues<RunOutcome>())
            Assert.Equal("не создано ни одного платежа", Assert.Single(FlawsOf(wanted, Samples.Outcomes(), Samples.EmptyQueue, Quiet)).Report);
    }

    [Theory]
    [InlineData(RunOutcome.Mix)]
    [InlineData(RunOutcome.Captured)]
    public void One_Payment_In_Progress_With_An_Empty_Queue_Makes_Any_Run_Invalid(RunOutcome wanted)
    {
        var flaw = Assert.Single(FlawsOf(wanted, Samples.Outcomes(captured: 9999, inProgress: 1), Samples.EmptyQueue, Quiet));

        Assert.Contains("1 payments are still in progress", flaw.Log, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(RunOutcome.Mix)]
    [InlineData(RunOutcome.Captured)]
    public void Busy_Laptop_Makes_Any_Run_Invalid_And_Names_The_Process(RunOutcome wanted)
    {
        Assert.Empty(FlawsOf(wanted, Samples.Outcomes(captured: 100), Samples.EmptyQueue, Busy(chrome: 0.69)));
        var flaw = Assert.Single(FlawsOf(wanted, Samples.Outcomes(captured: 100), Samples.EmptyQueue, Busy(chrome: 1.38)));

        Assert.Contains("used 1.38 logical processors, more than 0.7: chrome.exe 1.38", flaw.Log, StringComparison.Ordinal);
        Assert.Contains("заняли 1,38 логического процессора, больше 0,7: `chrome.exe` 1,38", flaw.Report, StringComparison.Ordinal);
    }

    [Fact]
    public void Limit_Of_The_Foreign_Processes_Is_The_One_Given()
    {
        var payments = Samples.Outcomes(captured: 100);

        Assert.Empty(FlawsOf(RunOutcome.Mix, payments, Samples.EmptyQueue, Busy(chrome: 1.38), maxForeignCores: 1.5));
        var flaw = Assert.Single(FlawsOf(RunOutcome.Mix, payments, Samples.EmptyQueue, Busy(chrome: 0.69), maxForeignCores: 0.25));

        Assert.Contains("more than 0.25:", flaw.Log, StringComparison.Ordinal);
        Assert.Contains("больше 0,25:", flaw.Report, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false, "инварианты журнала нарушены")]
    [InlineData(null, "`/invariants` не ответил, журнал не проверен")]
    public void Ledger_That_Is_Not_Known_To_Be_Right_Makes_The_Repeat_Invalid(bool? invariants, string reason)
    {
        var result = Repeat(invariants: invariants);

        Assert.Equal(reason, Assert.Single(result.Flaws).Report);
        Assert.False(result.Valid);
        Assert.False(result.Passed);
    }

    [Fact]
    public void Lost_Posting_Makes_The_Repeat_Invalid_Though_The_Invariants_Hold()
    {
        // Two payments captured, one booked, one event rejected: the books that are there are right.
        var result = Samples.Repeat(MatrixRun.Step(1000), 0, Samples.Outcomes(captured: 2), Quiet, invariants: true, losses: new LedgerLosses(Missing: 1, RejectedEvents: 1));

        Assert.Equal(
            ["проведённых платежей без проводок в журнале: 1 из 2", "Ledger отклонил событий за повтор: 1 (таблица `rejected_events`)"],
            result.Flaws.Select(flaw => flaw.Report));
        Assert.False(result.Passed);
    }

    [Fact]
    public void Rejected_Event_Alone_Makes_The_Repeat_Invalid() =>
        Assert.Contains("rejected 3 events",
            Assert.Single(RepeatFlaw.OfLosses(new LedgerLosses(Missing: 0, RejectedEvents: 3), Samples.Outcomes(captured: 2), Samples.EmptyQueue)).Log, StringComparison.Ordinal);

    [Fact]
    public void Payment_Without_Postings_May_Only_Be_Late_While_Recovery_Is_At_Work() =>
        Assert.Empty(RepeatFlaw.OfLosses(new LedgerLosses(Missing: 5, RejectedEvents: 0), Samples.Outcomes(captured: 100), NotEmpty));

    [Theory]
    [InlineData(1000, true)]    // 1 % of the 100 000 planned: 1000/s for 100 s
    [InlineData(1001, false)]
    public void Repeat_Without_The_Whole_Load_Is_Valid_But_Does_Not_Pass(long dropped, bool delivered)
    {
        var result = Repeat(dropped: dropped);

        Assert.True(result.Valid);
        Assert.Equal((delivered, delivered), (result.LoadDelivered, result.Passed));
    }

    [Theory]
    [InlineData(1000, 0, true)]     // 1 % of the 100 000 planned, together
    [InlineData(1001, 0, false)]
    [InlineData(600, 401, false)]
    [InlineData(99_999, 0, false)]  // one payment got through the limiter
    public void Payments_The_Limiter_Refused_To_The_Others_Are_Load_Not_Delivered(long rateLimited, long dropped, bool delivered)
    {
        var result = Samples.Repeat(MatrixRun.Step(1000), 0, Samples.Outcomes(captured: 1), Quiet, dropped: dropped, otherRateLimited: rateLimited);

        Assert.True(result.Valid);
        Assert.Equal((delivered, delivered), (result.LoadDelivered, result.Passed));
    }

    [Theory]
    [InlineData(6, false)]
    [InlineData(5, true)]
    public void Hot_429s_Are_Expected_Only_With_The_Limiter(int scenario, bool delivered)
    {
        var run = MatrixRun.All.Single(r => r.Id == scenario);
        var sample = Samples.Repeat(run, 0, Samples.Outcomes(captured: 15_000), Quiet);
        var result = sample with { K6 = sample.K6 with { HotRequests = 135_000, HotRateLimited = 135_000 } };

        Assert.True(result.Valid);
        Assert.Equal((delivered, delivered), (result.LoadDelivered, result.Passed));
    }

    [Fact]
    public void Threshold_Of_The_Dropped_Iterations_Is_Not_One_Of_Performance()
    {
        Assert.True(Repeat(crossed: "dropped_iterations rate<10").PerformancePassed);

        var slow = Repeat(crossed: "http_req_duration{merchant:other} p(99)<500");
        Assert.True(slow.Valid);
        Assert.Equal((false, false), (slow.PerformancePassed, slow.Passed));
    }

    private static RunResult Repeat(bool? invariants = true, long dropped = 0, params string[] crossed) =>
        Samples.Repeat(MatrixRun.Step(1000), 0, Samples.Outcomes(captured: 100), Quiet, invariants: invariants, dropped: dropped, crossed: crossed);

    private static IReadOnlyList<RepeatFlaw> FlawsOf(
        RunOutcome wanted, PaymentOutcomes outcomes, QueueWait queue, PaymentCost cost, double maxForeignCores = RepeatFlaw.DefaultMaxForeignCores) =>
        RepeatFlaw.Of(wanted, outcomes, queue, cost, maxForeignCores);

    // A load that held Postgres busy, and the browser with so many logical processors.
    private static PaymentCost Busy(double chrome) => new(
        Samples.Window(30, commits: 0),
        Samples.Window(100, commits: 0, (PaymentCost.Postgres, 300), ("chrome.exe", chrome * 100)),
        BusyShare: null,
        FinalPayments: 100);

    private static PaymentOutcomes Pure(RunOutcome wanted, long reached, long other) => wanted switch
    {
        RunOutcome.Captured => Samples.Outcomes(captured: reached, declined: other),
        RunOutcome.Declined => Samples.Outcomes(declined: reached, captured: other),
        _ => Samples.Outcomes(voided: reached, captured: other),
    };
}
