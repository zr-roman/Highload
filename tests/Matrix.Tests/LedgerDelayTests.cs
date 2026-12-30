namespace Matrix.Tests;

/// <summary>How long the payments took to reach the ledger: from the time they became captured to the time of their postings.</summary>
public class LedgerDelayTests
{
    private static readonly DateTime CapturedAt = new(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void Percentiles_Are_Delays_Some_Payment_Had()
    {
        // 1 to 200 ms, not in order.
        var written = Enumerable.Range(1, 200).Reverse().ToDictionary(_ => Guid.NewGuid(), delay => CapturedAt.AddMilliseconds(delay));

        Assert.Equal(new LedgerDelay(P50: 100, P99: 198), LedgerDelay.Of(written.ToDictionary(payment => payment.Key, _ => CapturedAt), written));
    }

    [Fact]
    public void Every_Payment_Is_Measured_From_Its_Own_Capture()
    {
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());

        var delay = LedgerDelay.Of(
            captured: new Dictionary<Guid, DateTime> { [first] = CapturedAt, [second] = CapturedAt.AddSeconds(5) },
            written: new Dictionary<Guid, DateTime> { [second] = CapturedAt.AddSeconds(5.03), [first] = CapturedAt.AddSeconds(0.01) });

        Assert.Equal(new LedgerDelay(P50: 10, P99: 30), delay);
    }

    [Fact]
    public void Payments_On_One_Side_Alone_Are_Left_Out()
    {
        var (both, notWritten, ofTheWarmUp) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var captured = new Dictionary<Guid, DateTime> { [both] = CapturedAt, [notWritten] = CapturedAt };

        Assert.Equal(
            new LedgerDelay(P50: 7, P99: 7),
            LedgerDelay.Of(captured, new Dictionary<Guid, DateTime> { [both] = CapturedAt.AddMilliseconds(7), [ofTheWarmUp] = CapturedAt.AddMilliseconds(900) }));
        Assert.Null(LedgerDelay.Of(captured, new Dictionary<Guid, DateTime>()));
    }

    [Fact]
    public void Captured_Payment_Without_A_Posting_Is_Missing_And_Not_Only_Left_Out()
    {
        var (booked, lost, ofTheWarmUp) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var captured = new Dictionary<Guid, DateTime> { [booked] = CapturedAt, [lost] = CapturedAt };
        var written = new Dictionary<Guid, DateTime> { [booked] = CapturedAt.AddMilliseconds(10), [ofTheWarmUp] = CapturedAt };

        Assert.Equal([lost], LedgerDelay.MissingOf(captured, written));
        Assert.Equal(new LedgerDelay(P50: 10, P99: 10), LedgerDelay.Of(captured, written));
    }
}
