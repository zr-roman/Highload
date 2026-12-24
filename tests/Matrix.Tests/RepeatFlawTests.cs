namespace Matrix.Tests;

/// <summary>Which repeats count: the queue of recovery was empty in time, and a pure run is pure.</summary>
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
    public void One_Payment_In_Progress_Makes_A_Pure_Run_Invalid()
    {
        var flaw = Assert.Single(FlawsOf(RunOutcome.Captured, Samples.Outcomes(captured: 9999, inProgress: 1), Samples.EmptyQueue, Quiet));

        Assert.Contains("1 payments are still in progress", flaw.Log, StringComparison.Ordinal);
    }

    [Fact]
    public void Pure_Run_Without_Payments_Is_Invalid() =>
        Assert.Single(FlawsOf(RunOutcome.Voided, Samples.Outcomes(), Samples.EmptyQueue, Quiet));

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
