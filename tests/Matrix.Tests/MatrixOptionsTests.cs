using Npgsql;

namespace Matrix.Tests;

public class MatrixOptionsTests
{
    [Fact]
    public void Without_Options_The_Six_Runs_Of_The_Matrix_Are_Mixed()
    {
        var options = MatrixOptions.Parse([]);

        Assert.Equal(["1", "2", "3", "4", "5", "6"], options.SelectedRuns.Select(run => run.Name));
        Assert.Equal(30, options.BackgroundSeconds);
        Assert.False(options.Fresh);
    }

    [Fact]
    public void Rates_Replace_The_Runs_With_Steps_Without_A_Hot_Merchant()
    {
        var steps = MatrixOptions.Parse(["--rates", "1000,1250,1000", "--background", "10"]).SelectedRuns.ToList();

        Assert.Equal([1000, 1250], steps.Select(step => step.Rate));
        Assert.All(steps, step => Assert.True(step.Limiter && !step.HasHotMerchant && step.Outcome == RunOutcome.Mix));
    }

    [Fact]
    public void Every_Rate_Is_Run_For_Every_Outcome()
    {
        var options = MatrixOptions.Parse(["--rates", "1000,1500", "--outcomes", "mix,captured,declined,voided"]);

        Assert.Equal(
            ["1000", "1000-captured", "1000-declined", "1000-voided", "1500", "1500-captured", "1500-declined", "1500-voided"],
            options.SelectedRuns.Select(run => run.Name));
    }

    [Theory]
    [InlineData(RunOutcome.Mix, "1000b")]
    [InlineData(RunOutcome.Declined, "1000-declined-b")]
    public void Label_Of_A_Repeat_Names_The_Rate_The_Outcome_And_The_Letter(RunOutcome outcome, string label) =>
        Assert.Equal(label, (MatrixRun.Step(1000) with { Outcome = outcome }).Label(repeat: 1));

    [Theory]
    [InlineData("--rates needs a value", "--rates")]
    [InlineData("--rates names no rate", "--rates", ",")]
    [InlineData("--rates takes a whole number from 10", "--rates", "1000,9")]
    [InlineData("--rates takes a whole number from 10", "--rates", "fast")]
    [InlineData("--rates replaces the runs", "--rates", "1000", "--runs", "1")]
    [InlineData("--rate requires --runs 3", "--rate", "500")]
    [InlineData("--outcomes takes mix, captured, declined and voided, got refused", "--outcomes", "refused")]
    [InlineData("--outcomes names no outcome", "--outcomes", ",")]
    [InlineData("do not go with --antifraud or --bank-fails-hot", "--outcomes", "voided", "--bank-fails-hot")]
    [InlineData("--background takes a whole number from 10", "--background", "5")]
    [InlineData("--duration takes a whole number from 10", "--duration", "-1")]
    [InlineData("--max-foreign-cores takes a number above 0", "--max-foreign-cores", "0")]
    [InlineData("--max-foreign-cores takes a number above 0, with a dot", "--max-foreign-cores", "0,7")]
    [InlineData("--reset-on-close takes on or off, got yes", "--reset-on-close", "yes")]
    [InlineData("--insert-batching takes on or off, got 1", "--insert-batching", "1")]
    [InlineData("--transition-batching takes on or off, got 1", "--transition-batching", "1")]
    [InlineData("--stale-index takes on or off, got yes", "--stale-index", "yes")]
    [InlineData("--relay-pause takes a whole number from 0, got -1", "--relay-pause", "-1")]
    [InlineData("--kafka-trace takes on or off, got 1", "--kafka-trace", "1")]
    [InlineData("--prefill needs --fresh", "--prefill", "100")]
    [InlineData("Unknown option --step", "--step", "1000")]
    public void Wrong_Options_Stop_The_Matrix_With_The_Reason(string reason, params string[] args) =>
        Assert.Contains(reason, Assert.Throws<MatrixException>(() => MatrixOptions.Parse(args)).Message.Split('\n')[0], StringComparison.Ordinal);

    [Fact]
    public void Reset_Of_Connections_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).ResetOnClose);
        Assert.True(MatrixOptions.Parse(["--rates", "1000", "--reset-on-close", "on"]).ResetOnClose);
        Assert.False(MatrixOptions.Parse(["--rates", "1000", "--reset-on-close", "off"]).ResetOnClose);
    }

    [Fact]
    public void Group_Insert_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).InsertBatching);
        Assert.True(MatrixOptions.Parse(["--rates", "1000", "--insert-batching", "on"]).InsertBatching);
        Assert.False(MatrixOptions.Parse(["--rates", "1000", "--insert-batching", "off"]).InsertBatching);
    }

    [Fact]
    public void Group_Write_Of_Transitions_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).TransitionBatching);
        Assert.True(MatrixOptions.Parse(["--rates", "1000", "--transition-batching", "on"]).TransitionBatching);
        Assert.False(MatrixOptions.Parse(["--rates", "1000", "--transition-batching", "off"]).TransitionBatching);
    }

    [Fact]
    public void Wait_Of_Authorized_For_The_Disk_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).AsyncAuthorized);
        Assert.True(MatrixOptions.Parse(["--rates", "1000", "--async-authorized", "on"]).AsyncAuthorized);
        Assert.False(MatrixOptions.Parse(["--rates", "1000", "--async-authorized", "off"]).AsyncAuthorized);
    }

    [Fact]
    public void Pause_Of_The_Relay_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).RelayPauseMs);
        Assert.Equal(20, MatrixOptions.Parse(["--rates", "1000", "--relay-pause", "20"]).RelayPauseMs);
        Assert.Equal(0, MatrixOptions.Parse(["--rates", "1000", "--relay-pause", "0"]).RelayPauseMs);
    }

    [Fact]
    public void Trace_Through_Kafka_Is_As_In_The_Settings_Unless_The_Option_Is_Given()
    {
        Assert.Null(MatrixOptions.Parse(["--rates", "1000"]).KafkaTrace);
        Assert.True(MatrixOptions.Parse(["--rates", "1000", "--kafka-trace", "on"]).KafkaTrace);
        Assert.False(MatrixOptions.Parse(["--rates", "1000", "--kafka-trace", "off"]).KafkaTrace);
    }

    [Fact]
    public void Limit_Of_The_Foreign_Processes_Is_0_7_Unless_The_Option_Is_Given()
    {
        Assert.Equal(0.7, MatrixOptions.Parse(["--rates", "1000"]).MaxForeignCores);
        Assert.Equal(1.25, MatrixOptions.Parse(["--rates", "1000", "--max-foreign-cores", "1.25"]).MaxForeignCores);
    }

    [Theory]
    [InlineData("")]
    [InlineData(";No Reset On Close=true")]
    public void Connection_String_With_Another_Reset_Keeps_Everything_Else(string reset)
    {
        const string timeouts = "-c idle_in_transaction_session_timeout=15s -c statement_timeout=5s";
        var settings = Samples.Settings with { PaymentsDatabase = $"Host=localhost;Port=5433;Database=payments;Maximum Pool Size=16;Options={timeouts}{reset}" };

        Assert.Equal(reset.Length == 0, settings.ResetsOnClose);
        foreach (var resets in new[] { true, false })
        {
            var changed = new NpgsqlConnectionStringBuilder(settings.PaymentsDatabaseWith(resets));

            Assert.Equal(!resets, changed.NoResetOnClose);
            Assert.Equal(timeouts, changed.Options);
            Assert.Equal(("localhost", 5433, "payments", 16), (changed.Host, changed.Port, changed.Database, changed.MaxPoolSize));
        }
    }

    [Fact]
    public void Mixed_Outcome_Goes_With_A_Failing_Bank() =>
        Assert.True(MatrixOptions.Parse(["--runs", "3", "--outcomes", "mix", "--bank-fails-hot"]).BankFailsHot);
}
