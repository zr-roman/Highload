using Microsoft.Extensions.Http.Resilience;

using Grpc.Core;
using Polly;
using Polly.CircuitBreaker;
using Polly.Retry;

namespace Payments.Api.Antifraud;

public static class AntifraudServiceCollectionExtensions
{
    public static void AddAntifraud(this IServiceCollection services, IConfigurationSection section)
    {
        var options = section.Get<AntifraudOptions>() ?? new AntifraudOptions();
        switch (options.Mode)
        {
            case AntifraudMode.Fake:
                services.AddSingleton<IAntifraud, FakeAntifraud>();
                break;
            case AntifraudMode.Http:
                services.AddHttpAntifraud(section);
                break;
            case AntifraudMode.Grpc:
                AddGrpcAntifraud(services, options);
                break;
            default:
                throw new InvalidOperationException($"Unsupported Antifraud:Mode: {options.Mode}");
        }
    }

    private static void AddGrpcAntifraud(IServiceCollection services, AntifraudOptions options)
    {
        if (!options.GrpcAddress.IsAbsoluteUri || options.GrpcAddress.Scheme is not ("http" or "https"))
            throw new InvalidOperationException("Antifraud:GrpcAddress must be an absolute HTTP or HTTPS URI");

        if (options.Resilience.AttemptTimeout.Timeout <= TimeSpan.Zero)
            throw new InvalidOperationException("Antifraud:Resilience:AttemptTimeout:Timeout must be positive");

        if (options.GrpcChannelCount is < 1 or > 32)
            throw new InvalidOperationException("Antifraud:GrpcChannelCount must be from 1 to 32");

        services.AddGrpcClient<V1.Antifraud.AntifraudClient>(o => o.Address = options.GrpcAddress);
        for (var i = 0; i < options.GrpcChannelCount; i++)
            services.AddGrpcClient<V1.Antifraud.AntifraudClient>($"antifraud-channel-{i}", o => o.Address = options.GrpcAddress)
                .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler());
        services.AddSingleton<GrpcAntifraudClients>();
        services.AddTransient<IAntifraud, GrpcAntifraud>();

        AddGrpcResilience(services, options.Resilience);
    }

    // gRPC failures arrive in trailers, often on HTTP 200. Retry and count failures around the completed RPC.
    private static void AddGrpcResilience(IServiceCollection services, HttpStandardResilienceOptions options)
    {
        var transient = new PredicateBuilder().Handle<RpcException>(GrpcAntifraud.IsTransient);
        services.AddResiliencePipeline(GrpcAntifraud.PipelineName, builder => builder
            .AddConcurrencyLimiter(options.RateLimiter.DefaultRateLimiterOptions)
            .AddTimeout(options.TotalRequestTimeout.Timeout)
            .AddRetry(new RetryStrategyOptions
            {
                ShouldHandle = transient,
                MaxRetryAttempts = options.Retry.MaxRetryAttempts,
                Delay = options.Retry.Delay,
                BackoffType = options.Retry.BackoffType,
                UseJitter = options.Retry.UseJitter,
            })
            .AddCircuitBreaker(new CircuitBreakerStrategyOptions
            {
                ShouldHandle = transient,
                FailureRatio = options.CircuitBreaker.FailureRatio,
                MinimumThroughput = options.CircuitBreaker.MinimumThroughput,
                SamplingDuration = options.CircuitBreaker.SamplingDuration,
                BreakDuration = options.CircuitBreaker.BreakDuration,
            }));
    }

    /// <summary>
    /// The antifraud client: HttpAntifraud behind a standard resilience pipeline of its own, both configured from the
    /// Antifraud section. Program.cs and the tests register it here, so the tests exercise the pipeline the service runs.
    /// </summary>
    /// <remarks>
    /// Its own pipeline, not the bank's: its own timeouts, sized to a check that answers in milliseconds, and its own
    /// circuit breaker, so an antifraud that is down opens no circuit on the way to the bank, and the other way round.
    /// </remarks>
    public static IHttpClientBuilder AddHttpAntifraud(this IServiceCollection services, IConfigurationSection antifraud)
    {
        var baseAddress = antifraud.Get<AntifraudOptions>()?.BaseAddress ?? new AntifraudOptions().BaseAddress;
        var client = services.AddHttpClient<IAntifraud, HttpAntifraud>(http => http.BaseAddress = baseAddress);
        // Retrying POST is safe here only because antifraud stores its decision by paymentId.
        client.AddStandardResilienceHandler(antifraud.GetSection("Resilience"));
        if (BenchDiagnostics.Enabled)
            client.AddHttpMessageHandler(() => new BenchAttemptHandler());
        return client;
    }
}
