using System.Diagnostics;
using History.Service.Consuming;
using History.Service.History;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Platform;

namespace History.Service.Tests;

/// <summary>A wrong setting stops the service, --backfill or --verify at the start, and says which one it is. No containers here.</summary>
public sealed class HistorySettingsTests
{
    private const string Variable = "History__VerifySettleSeconds";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("history", 500, 50, 1_000, true)]
    [InlineData("history", 1, 1, 100, true)]            // a BulkWrite for every payment, on purpose
    [InlineData("history", 500, 1_000, 60_000, true)]
    [InlineData("", 500, 50, 1_000, false)]
    [InlineData(" ", 500, 50, 1_000, false)]
    [InlineData("history", 0, 50, 1_000, false)]
    [InlineData("history", 500, -1, 1_000, false)]
    [InlineData("history", 500, 0, 1_000, false)]       // the same as BatchSize = 1, and nobody would see it
    [InlineData("history", 500, 1_001, 1_000, false)]
    [InlineData("history", 500, 50, 0, false)]          // a hot loop while MongoDB refuses the batch
    [InlineData("history", 500, 50, 99, false)]
    [InlineData("history", 500, 50, 60_001, false)]
    public void Consumer_Settings_Out_Of_Range_Stop_The_Service_At_Start(
        string group, int batchSize, int batchDelay, int retryDelay, bool valid)
    {
        var configuration = Configuration(new()
        {
            ["Consumer:GroupId"] = group,
            ["Consumer:BatchSize"] = $"{batchSize}",
            ["Consumer:MaxBatchDelayMs"] = $"{batchDelay}",
            ["Consumer:RetryDelayMs"] = $"{retryDelay}",
        });

        AssertStarts(new ServiceCollection().AddHistoryConsumer(configuration.GetSection("Consumer")), valid);
    }

    [Theory]
    [InlineData("history", true)]
    [InlineData("", false)]
    [InlineData(" ", false)]
    public void Empty_Database_Stops_The_Service_At_Start(string database, bool valid)
    {
        var configuration = Configuration(new() { ["History:Database"] = database });

        AssertStarts(new ServiceCollection().AddHistoryStore(configuration.GetSection("History")), valid);
    }

    [Theory]
    [InlineData(null, 30)]
    [InlineData("", 30)]
    [InlineData("0", 0)]            // no wait: what is absent is lost
    [InlineData("45", 45)]
    [InlineData("3600", 3_600)]
    public void Settle_Time_Is_Read_In_Seconds(string? value, int seconds) =>
        Assert.Equal(TimeSpan.FromSeconds(seconds), SettleTime.Parse(Variable, value));

    [Theory]
    [InlineData("30s")]
    [InlineData(" ")]
    [InlineData("-1")]
    [InlineData("1.5")]
    [InlineData("3601")]
    [InlineData("99999999999")]     // does not fit an int
    public void Settle_Time_That_Cannot_Be_Used_Is_An_Error_And_Not_The_Default(string value)
    {
        var error = Assert.Throws<InvalidOperationException>(() => SettleTime.Parse(Variable, value));

        Assert.Contains(Variable, error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, "history")]
    [InlineData("archive", "archive")]
    public void Database_Of_The_Commands_Is_Read_From_The_Environment(string? value, string database) =>
        Assert.Equal(database, HistoryOptions.FromDatabase(value).Database);

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public void Empty_Database_Of_The_Commands_Is_An_Error_And_Not_The_Default(string value)
    {
        var error = Assert.Throws<InvalidOperationException>(() => HistoryOptions.FromDatabase(value));

        Assert.Contains(HistoryOptions.DatabaseVariable, error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("--verify", Variable, "30s", "must be a whole number of seconds")]
    [InlineData("--verify", HistoryOptions.DatabaseVariable, " ", "must not be empty")]
    [InlineData("--backfill", HistoryOptions.DatabaseVariable, " ", "must not be empty")]
    public async Task Command_With_A_Wrong_Setting_Fails_Before_It_Reads_Anything(
        string command, string variable, string value, string reason)
    {
        var processInfo = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        processInfo.ArgumentList.Add(typeof(HistoryVerification).Assembly.Location);
        processInfo.ArgumentList.Add(command);

        // Nobody listens there: a command that got as far as the databases would fail with another error.
        processInfo.Environment["ConnectionStrings__Payments"] = "Host=127.0.0.1;Port=1;Database=payments;Username=app";
        processInfo.Environment["ConnectionStrings__History"] = "mongodb://127.0.0.1:1";
        processInfo.Environment[variable] = value;

        using var process = Process.Start(processInfo) ?? throw new InvalidOperationException($"Could not start {command}.");
        var stdout = process.StandardOutput.ReadToEndAsync(Ct);
        var stderr = process.StandardError.ReadToEndAsync(Ct);
        await process.WaitForExitAsync(Ct);
        await stdout;

        Assert.NotEqual(0, process.ExitCode);
        Assert.Contains($"{variable} {reason}", await stderr, StringComparison.Ordinal);
    }

    private static IConfiguration Configuration(Dictionary<string, string?> settings) =>
        new ConfigurationBuilder().AddInMemoryCollection(settings).Build();

    private static void AssertStarts(IServiceCollection services, bool valid)
    {
        using var provider = services.BuildServiceProvider();

        var error = Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);    // what the host calls first

        Assert.Equal(valid, error is null);
        if (!valid)
            Assert.IsType<OptionsValidationException>(error);
    }
}
