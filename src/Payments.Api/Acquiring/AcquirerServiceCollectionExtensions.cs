using Microsoft.Extensions.Http.Resilience;

namespace Payments.Api.Acquiring;

public static class AcquirerServiceCollectionExtensions
{
    /// <summary>
    /// <see cref="IAcquirer"/> of the configured mode, the bank over HTTP or the stand-in, from the Acquirer section.
    /// </summary>
    public static IServiceCollection AddAcquirer(this IServiceCollection services, IConfigurationSection acquirer)
    {
        services.AddOptions<AcquirerOptions>()
            .Bind(acquirer)
            .Validate(o => o.IsValid, "Acquirer: LatencyMs must be 0 or more, DeclineRatePercent from 0 to 100, " +
                "Mode Fake or Http, BaseAddress an absolute http or https address")
            .ValidateOnStart();

        if ((acquirer.Get<AcquirerOptions>() ?? new AcquirerOptions()).Mode == AcquirerMode.Http)
            services.AddHttpAcquirer(acquirer);
        else
            services.AddSingleton<IAcquirer, FakeAcquirer>();

        return services;
    }

    /// <summary>
    /// The bank client: HttpAcquirer behind the standard resilience pipeline, both configured from the Acquirer section.
    /// Program.cs and the tests register it here, so the tests exercise the pipeline the service actually runs.
    /// </summary>
    public static IHttpClientBuilder AddHttpAcquirer(this IServiceCollection services, IConfigurationSection acquirer)
    {
        var baseAddress = acquirer.Get<AcquirerOptions>()?.BaseAddress ?? new AcquirerOptions().BaseAddress;

        var client = services.AddHttpClient<IAcquirer, HttpAcquirer>(http => http.BaseAddress = baseAddress);

        // Retrying POST is safe here only because the bank is idempotent by paymentId.
        client.AddStandardResilienceHandler(acquirer.GetSection("Resilience"))
            // One pipeline per key: the settings above, but a circuit breaker and a limit of concurrent calls of its own (BankPipeline).
            .SelectPipelineBy(_ => request =>
                request.Options.TryGetValue(BankPipeline.Key, out var pipeline) ? pipeline : BankPipeline.Shared);

        return client;
    }
}
