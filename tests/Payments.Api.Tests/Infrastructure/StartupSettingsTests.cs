using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Payments.Api.Acquiring;
using Payments.Api.Outbox;
using Payments.Api.Payments;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>The sections Fees, Acquirer and Outbox: a wrong value stops the service at the start, not at a payment.</summary>
public sealed class StartupSettingsTests
{
    [Theory]
    [InlineData("0", true)]
    [InlineData("200", true)]
    [InlineData("10000", true)]
    [InlineData("-1", false)]
    [InlineData("10001", false)]
    public void Fee_Is_From_Nothing_To_The_Whole_Payment(string bps, bool valid) =>
        Check(valid, StartError("Fees:Bps", bps));

    [Theory]
    [InlineData("Acquirer:LatencyMs", "0", true)]
    [InlineData("Acquirer:LatencyMs", "-1", false)]
    [InlineData("Acquirer:DeclineRatePercent", "0", true)]
    [InlineData("Acquirer:DeclineRatePercent", "100", true)]
    [InlineData("Acquirer:DeclineRatePercent", "-1", false)]
    [InlineData("Acquirer:DeclineRatePercent", "101", false)]
    [InlineData("Acquirer:Mode", "Http", true)]
    [InlineData("Acquirer:Mode", "7", false)]
    [InlineData("Acquirer:BaseAddress", "https://bank.example/", true)]
    [InlineData("Acquirer:BaseAddress", "bank/api", false)]
    [InlineData("Acquirer:BaseAddress", "ftp://bank.example/", false)]
    public void Acquirer_Settings_Out_Of_Range_Stop_The_Service_At_Start(string key, string value, bool valid) =>
        Check(valid, StartError(key, value));

    [Theory]
    [InlineData("Outbox:BatchSize", "1", true)]
    [InlineData("Outbox:BatchSize", "0", false)]
    [InlineData("Outbox:IdleDelayMs", "1000", true)]     // as long as the longest pause by default
    [InlineData("Outbox:IdleDelayMs", "1001", false)]
    [InlineData("Outbox:IdleDelayMs", "0", false)]
    [InlineData("Outbox:MaxIdleDelayMs", "19", false)]   // the first pause is 20 by default
    [InlineData("Outbox:BusyDelayMs", "20", true)]
    [InlineData("Outbox:BusyDelayMs", "-1", false)]
    public void Outbox_Settings_Out_Of_Range_Stop_The_Service_At_Start(string key, string value, bool valid) =>
        Check(valid, StartError(key, value));

    [Theory]
    [InlineData("Fees:Bps")]
    [InlineData("Outbox:BatchSize")]
    public void A_Value_That_Is_Not_A_Number_Stops_The_Service_At_Start(string key) =>
        Assert.IsType<InvalidOperationException>(StartError(key, "two"));

    [Fact]
    public void Settings_Left_Out_Are_Valid() => Assert.Null(StartError("Unrelated", "1"));

    [Fact]
    public void Largest_Fee_Of_The_Largest_Payment_Does_Not_Overflow() =>
        Assert.Equal(PaymentRules.MaxAmount, new FeeOptions { Bps = 10_000 }.Calculate(PaymentRules.MaxAmount));

    private static void Check(bool valid, Exception? error)
    {
        if (valid)
            Assert.Null(error);
        else
            Assert.IsType<OptionsValidationException>(error);
    }

    // Registered as Program.cs does it. The validator is what the host calls first.
    private static Exception? StartError(string key, string value)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Acquirer:Resilience:Retry:MaxRetryAttempts"] = "2",   // the pipeline of the mode Http does not take an empty section
                [key] = value,
            }).Build();
        using var provider = new ServiceCollection()
            .AddFees(configuration.GetSection("Fees"))
            .AddAcquirer(configuration.GetSection("Acquirer"))
            .AddOutboxRelay(configuration.GetSection("Outbox"))
            .BuildServiceProvider();

        return Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);
    }
}
