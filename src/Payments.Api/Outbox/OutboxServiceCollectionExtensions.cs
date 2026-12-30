namespace Payments.Api.Outbox;

public static class OutboxServiceCollectionExtensions
{
    /// <summary><see cref="OutboxRelay"/>, configured from the Outbox section. Program.cs and the tests register it here.</summary>
    public static IServiceCollection AddOutboxRelay(this IServiceCollection services, IConfigurationSection outbox)
    {
        services.AddOptions<OutboxOptions>()
            .Bind(outbox)
            .Validate(o => o.IsValid, "Outbox: BatchSize and IdleDelayMs must be positive, MaxIdleDelayMs not less than " +
                "IdleDelayMs, BusyDelayMs 0 or more")
            .ValidateOnStart();

        services.AddHostedService<OutboxRelay>();
        return services;
    }
}
