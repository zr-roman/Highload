using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Payments.Api.Payments;

namespace Payments.Api.Tests.Infrastructure;

public static class TransitionsWithoutBatches
{
    /// <summary>
    /// The transitions of the saga as Program.cs registers them, with the group write off, as it is by default: for tests
    /// that run no host, and so no writer of batches.
    /// </summary>
    public static IServiceCollection AddPaymentTransitions(this IServiceCollection services) =>
        services.AddPaymentTransitions(new ConfigurationBuilder().Build().GetSection("TransitionBatching"));
}
