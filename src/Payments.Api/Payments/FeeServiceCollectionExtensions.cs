namespace Payments.Api.Payments;

public static class FeeServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="FeeOptions"/> from the Fees section. Program.cs and the tests register it here. Checked at the start:
    /// the fee is first calculated at the capture, when the bank has already authorized the payment.
    /// </summary>
    public static IServiceCollection AddFees(this IServiceCollection services, IConfigurationSection fees)
    {
        services.AddOptions<FeeOptions>()
            .Bind(fees)
            .Validate(o => o.IsValid, "Fees: Bps must be from 0 to 10000")
            .ValidateOnStart();

        return services;
    }
}
