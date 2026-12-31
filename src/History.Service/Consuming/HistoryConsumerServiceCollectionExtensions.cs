using History.Service.Telemetry;

namespace History.Service.Consuming;

public static class HistoryConsumerServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="HistoryConsumer"/>, configured from the Consumer section. Program.cs and the tests register it here. It
    /// takes the store of the history and IConfiguration, for the address of Kafka, from the services.
    /// </summary>
    public static IServiceCollection AddHistoryConsumer(this IServiceCollection services, IConfigurationSection consumer)
    {
        services.AddOptions<ConsumerOptions>()
            .Bind(consumer)
            .Validate(o => o.IsValid, ConsumerOptions.Rules)
            .ValidateOnStart();

        services.AddSingleton<HistoryMetrics>();
        services.AddHostedService<HistoryConsumer>();
        return services;
    }
}
