using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;

namespace Ledger.Service.Consuming;

public static class PaymentsConsumerServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="PaymentsConsumer"/> with the ledger behind it, configured from the Consumer section. Program.cs and the
    /// tests register it here. It takes the data source of the ledger and TimeProvider from the services.
    /// </summary>
    public static IServiceCollection AddPaymentsConsumer(this IServiceCollection services, IConfigurationSection consumer)
    {
        services.AddOptions<ConsumerOptions>()
            .Bind(consumer)
            .Validate(o => o.IsValid, ConsumerOptions.Rules)
            .ValidateOnStart();

        services.AddSingleton<LedgerMetrics>();
        services.AddSingleton<ILedgerWriter, LedgerWriter>();
        services.AddHostedService<PaymentsConsumer>();
        return services;
    }
}
