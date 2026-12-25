using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

public static class PaymentTransitionsServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="PaymentTransitions"/> with the group write behind it, configured from the TransitionBatching section.
    /// Program.cs and the tests register it here. It takes <see cref="PaymentStore"/> and TimeProvider from the services.
    /// </summary>
    public static IServiceCollection AddPaymentTransitions(this IServiceCollection services, IConfigurationSection transitionBatching)
    {
        services.AddOptions<TransitionBatchingOptions>()
            .Bind(transitionBatching)
            .Validate(o => o.IsValid, "TransitionBatching: MaxBatchSize must be positive")
            .ValidateOnStart();

        services.AddSingleton<TransitionBatchingMetrics>();
        services.AddSingleton<PaymentTransitions>();

        // One and the same: the sagas leave their payments with them, the host runs their writers.
        services.AddSingleton<AuthorizedBatcher>();
        services.AddSingleton<CapturedBatcher>();
        services.AddHostedService(provider => provider.GetRequiredService<AuthorizedBatcher>());
        services.AddHostedService(provider => provider.GetRequiredService<CapturedBatcher>());
        return services;
    }
}
