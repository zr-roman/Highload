namespace Matrix.Tests;

/// <summary>Which repeats count: the queue of recovery was empty in time, and a pure run is pure.</summary>
public class RepeatFlawTests
{
    private static readonly QueueWait NotEmpty = new(null, new QueueState(1200, 7));

    [Fact]
    public void Mixed_Run_With_An_Empty_Queue_Is_Valid() =>
        Assert.Empty(RepeatFlaw.Of(RunOutcome.Mix, Samples.Outcomes(captured: 98, declined: 2), Samples.EmptyQueue));

    [Fact]
    public void Queue_Not_Empty_In_Time_Makes_Even_A_Mixed_Run_Invalid()
    {
        var flaw = Assert.Single(RepeatFlaw.Of(RunOutcome.Mix, Samples.Outcomes(captured: 98_800, inProgress: 1200), NotEmpty));

        Assert.Contains("did not empty within 5 min", flaw.Log, StringComparison.Ordinal);
        Assert.Contains("осталось 1 200, из них на ручном разборе — 7", flaw.Report, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(RunOutcome.Captured)]
    [InlineData(RunOutcome.Declined)]
    [InlineData(RunOutcome.Voided)]
    public void Pure_Run_Needs_99_Percent_Of_The_Outcome_It_Is_Named_For(RunOutcome wanted)
    {
        Assert.Empty(RepeatFlaw.Of(wanted, Pure(wanted, reached: 9900, other: 100), Samples.EmptyQueue));
        Assert.Single(RepeatFlaw.Of(wanted, Pure(wanted, reached: 9899, other: 101), Samples.EmptyQueue));
    }

    [Fact]
    public void Share_Of_A_Pure_Run_Is_Of_All_Payments_Made_Not_Of_The_Final_Ones()
    {
        // Every final payment is declined, but 5 % of those made have no final status.
        var flaws = RepeatFlaw.Of(RunOutcome.Declined, Samples.Outcomes(declined: 9500, inProgress: 500), Samples.EmptyQueue);

        Assert.Contains(flaws, flaw => flaw.Log.Contains("9500 of 10000 payments are declined", StringComparison.Ordinal));
        Assert.Contains(flaws, flaw => flaw.Report.Contains("`declined` — 9 500 из 10 000 созданных платежей", StringComparison.Ordinal));
    }

    [Fact]
    public void One_Payment_In_Progress_Makes_A_Pure_Run_Invalid()
    {
        var flaw = Assert.Single(RepeatFlaw.Of(RunOutcome.Captured, Samples.Outcomes(captured: 9999, inProgress: 1), Samples.EmptyQueue));

        Assert.Contains("1 payments are still in progress", flaw.Log, StringComparison.Ordinal);
    }

    [Fact]
    public void Pure_Run_Without_Payments_Is_Invalid() =>
        Assert.Single(RepeatFlaw.Of(RunOutcome.Voided, Samples.Outcomes(), Samples.EmptyQueue));

    private static PaymentOutcomes Pure(RunOutcome wanted, long reached, long other) => wanted switch
    {
        RunOutcome.Captured => Samples.Outcomes(captured: reached, declined: other),
        RunOutcome.Declined => Samples.Outcomes(declined: reached, captured: other),
        _ => Samples.Outcomes(voided: reached, captured: other),
    };
}
