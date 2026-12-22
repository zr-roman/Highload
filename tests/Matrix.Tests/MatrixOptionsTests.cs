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
    [InlineData("--prefill needs --fresh", "--prefill", "100")]
    [InlineData("Unknown option --step", "--step", "1000")]
    public void Wrong_Options_Stop_The_Matrix_With_The_Reason(string reason, params string[] args) =>
        Assert.Contains(reason, Assert.Throws<MatrixException>(() => MatrixOptions.Parse(args)).Message.Split('\n')[0], StringComparison.Ordinal);

    [Fact]
    public void Mixed_Outcome_Goes_With_A_Failing_Bank() =>
        Assert.True(MatrixOptions.Parse(["--runs", "3", "--outcomes", "mix", "--bank-fails-hot"]).BankFailsHot);
}
