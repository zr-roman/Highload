namespace Matrix.Tests;

/// <summary>The price of a payment: what the load used less what the idle stand uses in the same time, by the payments with a final status.</summary>
public class PaymentCostTests
{
    [Fact]
    public void Background_Is_Taken_Off_By_The_Second_Not_By_The_Window()
    {
        // 3 s of processor in 30 s of an idle stand are 0.1 a second: 15 s over the 150 s of the load, not 3 s.
        var cost = new PaymentCost(
            Background: Samples.Window(30, commits: 0, (PaymentCost.Postgres, 3)),
            Load: Samples.Window(150, commits: 0, (PaymentCost.Postgres, 415)),
            BusyShare: null,
            FinalPayments: 100_000);

        Assert.Equal(0.1, cost.BackgroundCores(PaymentCost.Postgres)!.Value, 6);
        Assert.Equal(4.0, cost.Milliseconds(PaymentCost.Postgres)!.Value, 6);
    }

    [Fact]
    public void Commits_Lose_Their_Background_Over_Their_Own_Window()
    {
        // The counters of the commits are read 12 s after the processor, in both windows: 42 s and 162 s here.
        var cost = new PaymentCost(
            Background: new CostWindow(TimeSpan.FromSeconds(30), null, CommitsLength: TimeSpan.FromSeconds(42), PaymentsCommits: 168, LedgerCommits: 42),
            Load: new CostWindow(TimeSpan.FromSeconds(150), null, CommitsLength: TimeSpan.FromSeconds(162), PaymentsCommits: 600_648, LedgerCommits: 1_162),
            BusyShare: null,
            FinalPayments: 100_000);

        Assert.Equal(6.0, cost.PaymentsCommits!.Value, 6);
        Assert.Equal(0.01, cost.LedgerCommits!.Value, 6);
    }

    [Theory]
    [InlineData(84L, 200_324L, 2.0)]                                       // 2 a second on the idle stand, 324 in the 162 s of the load
    [InlineData(84L, null, null)]
    [InlineData(null, 200_324L, null)]
    public void Writes_Of_The_Wal_Lose_Their_Background_As_The_Commits_Do(long? background, long? load, double? perPayment)
    {
        var cost = new PaymentCost(
            Background: Samples.Window(42, commits: 0) with { WalWrites = background },
            Load: Samples.Window(162, commits: 0) with { WalWrites = load },
            BusyShare: null,
            FinalPayments: 100_000);

        Assert.Equal(perPayment, cost.WalWrites);
    }

    [Fact]
    public void Process_That_Was_Not_In_The_Background_Is_Priced_Whole()
    {
        var cost = new PaymentCost(
            Samples.Window(30, commits: 0, (PaymentCost.Postgres, 3)),
            Samples.Window(100, commits: 0, (PaymentCost.K6, 50)),
            BusyShare: null,
            FinalPayments: 100_000);

        Assert.Equal(0.5, cost.Milliseconds(PaymentCost.K6)!.Value, 6);
    }

    [Fact]
    public void Process_That_Was_Not_Seen_Has_No_Price_Rather_Than_A_Zero()
    {
        var cost = Samples.Cost(postgresSeconds: 100, finalPayments: 1000);

        Assert.Null(cost.Milliseconds(PaymentCost.Ledger));
    }

    [Fact]
    public void Without_The_Processor_Meter_Only_The_Commits_Are_Priced()
    {
        var idle = new CostWindow(TimeSpan.FromSeconds(30), null, TimeSpan.FromSeconds(42), PaymentsCommits: 0, LedgerCommits: null);
        var load = new CostWindow(TimeSpan.FromSeconds(100), null, TimeSpan.FromSeconds(112), PaymentsCommits: 6000, LedgerCommits: null);
        var cost = new PaymentCost(idle, load, BusyShare: null, FinalPayments: 1000);

        Assert.Null(cost.Milliseconds(PaymentCost.Postgres));
        Assert.Null(cost.LedgerCommits);
        Assert.Equal(6.0, cost.PaymentsCommits!.Value, 6);
    }

    [Fact]
    public void Docker_And_The_Whole_Stand_Are_Priced_Without_The_Foreign_Processes()
    {
        // 100 s of load after an idle stand: Docker took 0.1 a second there, the browser 0.2.
        var cost = new PaymentCost(
            Samples.Window(50, commits: 0, ("vmmemWSL", 4), ("com.docker.backend.exe", 1), ("chrome.exe", 10)),
            Samples.Window(100, commits: 0, (PaymentCost.Postgres, 300), ("bank-emulator.exe", 30), ("vmmemWSL", 180), ("com.docker.backend.exe", 40), ("chrome.exe", 90)),
            BusyShare: null,
            FinalPayments: 100_000);

        Assert.Equal(2.1, cost.DockerMilliseconds!.Value, 6);
        Assert.Equal(5.4, cost.StandMilliseconds!.Value, 6);
    }

    [Fact]
    public void Docker_That_Was_Not_Seen_Has_No_Price_Rather_Than_A_Zero() =>
        Assert.Null(Samples.Cost(postgresSeconds: 100, finalPayments: 1000).DockerMilliseconds);

    [Fact]
    public void Foreign_Processes_Are_All_But_The_Stand_With_Its_Docker()
    {
        var cost = new PaymentCost(
            Samples.Window(30, commits: 0),
            Samples.Window(100, commits: 0, (PaymentCost.Postgres, 300), (PaymentCost.K6, 60), ("vmmemWSL", 120), ("chrome.exe", 40), ("MsMpEng.exe", 10)),
            BusyShare: null,
            FinalPayments: 1000);

        Assert.Equal(0.5, cost.ForeignCores!.Value, 6);
        Assert.Equal([("chrome.exe", 0.4)], cost.TopForeign(1));
    }

    [Fact]
    public void Without_The_Processor_Meter_Foreign_Processes_Are_Unknown()
    {
        var window = new CostWindow(TimeSpan.FromSeconds(30), null, TimeSpan.FromSeconds(42), PaymentsCommits: 0, LedgerCommits: null);

        Assert.Null(new PaymentCost(window, window, BusyShare: null, FinalPayments: 1).ForeignCores);
    }

    [Fact]
    public void Repeat_Without_A_Final_Payment_Has_No_Price()
    {
        var cost = Samples.Cost(postgresSeconds: 100, finalPayments: 0, commits: 500);

        Assert.Null(cost.Milliseconds(PaymentCost.Postgres));
        Assert.Null(cost.PaymentsCommits);
    }
}
