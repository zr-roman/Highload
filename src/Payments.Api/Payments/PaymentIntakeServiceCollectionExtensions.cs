using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

public static class PaymentIntakeServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="PaymentIntake"/> with the group insert behind it, configured from the InsertBatching section. Program.cs
    /// and the tests register it here. It takes <see cref="PaymentStore"/> and TimeProvider from the services.
    /// </summary>
    public static IServiceCollection AddPaymentIntake(this IServiceCollection services, IConfigurationSection insertBatching)
    {
        services.AddOptions<InsertBatchingOptions>()
            .Bind(insertBatching)
            .Validate(o => o.IsValid, $"InsertBatching: Window must be from 0 to {InsertBatchingOptions.MaxWindow}, " +
                "MaxBatchSize positive, QueueCapacity not less than MaxBatchSize")
            .ValidateOnStart();

        services.AddSingleton<InsertBatchingMetrics>();
        services.AddSingleton<PaymentInserter>();
        services.AddSingleton<PaymentIntake>();

        // One and the same: the requests leave their payments with it, the host runs its writer.
        services.AddSingleton<PaymentInsertBatcher>();
        services.AddHostedService(provider => provider.GetRequiredService<PaymentInsertBatcher>());
        return services;
    }
}
