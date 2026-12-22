namespace Matrix.Tests;

/// <summary>The processor time by process name, from snapshots of all processes that the test makes up.</summary>
public class ProcessorMeterTests
{
    private IReadOnlyList<ProcessTimes> processes = [];

    [Fact]
    public void Processes_Of_One_Name_Are_Added_Up_From_The_Start_Of_The_Meter()
    {
        processes = [Process(1, "postgres.exe", 100), Process(2, "postgres.exe", 50)];
        using var meter = Meter();
        processes = [Process(1, "postgres.exe", 103), Process(2, "postgres.exe", 54)];

        Assert.Equal(7, meter.Read().Seconds[PaymentCost.Postgres], 6);
    }

    [Fact]
    public void Process_Started_After_The_Meter_Is_Counted_From_Its_Start()
    {
        using var meter = Meter();
        processes = [Process(1, "k6.exe", 12)];

        Assert.Equal(12, meter.Read().Seconds[PaymentCost.K6], 6);
    }

    [Fact]
    public void Process_That_Has_Exited_Keeps_What_It_Had_Used_By_Its_Last_Snapshot()
    {
        using var meter = Meter();
        processes = [Process(1, "postgres.exe", 5)];
        meter.Read();
        processes = [];

        Assert.Equal(5, meter.Read().Seconds[PaymentCost.Postgres], 6);
    }

    [Fact]
    public void Reused_Process_Id_Does_Not_Take_Over_The_Time_Of_The_Old_Process()
    {
        processes = [Process(7, "postgres.exe", 100, started: 1)];
        using var meter = Meter();
        processes = [Process(7, "k6.exe", 3, started: 2)];

        var used = meter.Read().Seconds;

        Assert.Equal(3, used[PaymentCost.K6], 6);
        Assert.False(used.ContainsKey(PaymentCost.Postgres));
    }

    [Fact]
    public void Idle_Process_Of_Windows_Is_Not_Work()
    {
        using var meter = Meter();
        processes = [Process(0, "Idle", 1000), Process(1, "postgres.exe", 1)];

        Assert.Equal([PaymentCost.Postgres], meter.Read().Seconds.Keys);
    }

    // No ticks of its own: every snapshot is a Read of the test.
    private ProcessorMeter Meter() => new(() => processes, Timeout.InfiniteTimeSpan);

    private static ProcessTimes Process(long id, string name, double seconds, long started = 1) => new(id, started, name, TimeSpan.FromSeconds(seconds));
}
