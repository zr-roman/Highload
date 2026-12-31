using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.RateLimiting;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// HttpAntifraud registered the way Program.cs does it (AddHttpAntifraud), over StubAntifraudHandler instead of the
/// network, with the resilience settings from the service's appsettings.json. Its timeouts run on <see cref="Time"/>, so
/// a slow machine cannot use them up: an attempt has 50 ms, and the first one on a busy CI runner takes longer. Two
/// settings differ: the retry comes without a delay, which would wait for that clock, and <see cref="LargeMerchant"/>
/// gets a quota of its own.
/// The bank client sits in the same container, as in the service, to show the two pipelines do not share a breaker.
/// </summary>
public sealed class AntifraudHost : IDisposable
{
    /// <summary>A merchant with a quota of its own: "large" for antifraud.</summary>
    public const long LargeMerchant = 7;

    public const double LargeMerchantQuota = 1000;
    public const int LargeMerchantBurst = 2000;

    private readonly ServiceProvider services;

    public AntifraudHost(StubAntifraudHandler antifraud, StubBankHandler bank)
    {
        // appsettings.json of Payments.Api is copied next to the tests, with the project reference.
        var configuration = new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json")
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Antifraud:Resilience:Retry:Delay"] = "00:00:00",
                [$"RateLimiting:Merchant:Overrides:{LargeMerchant}:TokensPerSecond"] = LargeMerchantQuota.ToString(CultureInfo.InvariantCulture),
                [$"RateLimiting:Merchant:Overrides:{LargeMerchant}:Burst"] = LargeMerchantBurst.ToString(CultureInfo.InvariantCulture),
            })
            .Build();

        var section = configuration.GetSection("Antifraud");
        Attempts = 1 + section.GetValue<int>("Resilience:Retry:MaxRetryAttempts");
        AttemptTimeout = section.GetValue<TimeSpan>("Resilience:AttemptTimeout:Timeout");
        TotalTimeout = section.GetValue<TimeSpan>("Resilience:TotalRequestTimeout:Timeout");
        CircuitMinimumThroughput = section.GetValue<int>("Resilience:CircuitBreaker:MinimumThroughput");

        var collection = new ServiceCollection();
        collection.AddLogging();
        collection.AddSingleton<TimeProvider>(Time);        // the resilience pipelines take their clock from the container
        collection.AddOptions<MerchantRateLimitOptions>().Bind(configuration.GetSection("RateLimiting:Merchant"));
        collection.AddSingleton<MerchantQuotas>();
        collection.AddHttpAntifraud(section).ConfigurePrimaryHttpMessageHandler(() => antifraud);
        collection.AddHttpAcquirer(configuration.GetSection("Acquirer")).ConfigurePrimaryHttpMessageHandler(() => bank);
        services = collection.BuildServiceProvider();

        Antifraud = services.GetRequiredService<IAntifraud>();
        Acquirer = services.GetRequiredService<IAcquirer>();
    }

    public IAntifraud Antifraud { get; }

    public IAcquirer Acquirer { get; }

    /// <summary>The clock of the pipelines. It stands still until the test moves it.</summary>
    public FakeTimeProvider Time { get; } = new();

    /// <summary>The first try plus the retries, from the service's settings.</summary>
    public int Attempts { get; }

    public TimeSpan AttemptTimeout { get; }

    public TimeSpan TotalTimeout { get; }

    /// <summary>Failed attempts within the sampling window that open the circuit.</summary>
    public int CircuitMinimumThroughput { get; }

    public void Dispose() => services.Dispose();
}
