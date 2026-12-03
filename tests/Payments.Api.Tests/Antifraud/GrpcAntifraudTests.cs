using Grpc.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Payments.Api.Antifraud;
using Payments.Api.Antifraud.V1;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using GrpcClient = Payments.Api.Antifraud.V1.Antifraud.AntifraudClient;

namespace Payments.Api.Tests.Antifraud;

public sealed class GrpcAntifraudTests
{
    private static readonly Payment Payment = new(Guid.NewGuid(), 42, "key", "hash", 150000, "RUB", null,
        PaymentStatus.Authorized, DateTimeOffset.Parse("2026-11-21T12:00:00+03:00"));

    private sealed class Stub(Func<CheckPaymentRequest, CallOptions, Task<CheckPaymentReply>> reply) : GrpcClient
    {
        public List<CheckPaymentRequest> Requests { get; } = [];

        public override AsyncUnaryCall<CheckPaymentReply> CheckPaymentAsync(CheckPaymentRequest request, CallOptions options)
        {
            Requests.Add(request);
            return new(reply(request, options), Task.FromResult(new Metadata()), () => Status.DefaultSuccess,
                () => new Metadata(), () => { });
        }
    }

    private static ServiceProvider Services(Stub stub)
    {
        var config = new ConfigurationBuilder().SetBasePath(AppContext.BaseDirectory).AddJsonFile("appsettings.json")
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Antifraud:Mode"] = "Grpc",
                ["Antifraud:Resilience:TotalRequestTimeout:Timeout"] = "00:00:03",
                ["RateLimiting:Merchant:Overrides:42:TokensPerSecond"] = "1000",
                ["RateLimiting:Merchant:Overrides:42:Burst"] = "2000",
            }).Build();
        var section = config.GetSection("Antifraud");
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<MerchantRateLimitOptions>(config.GetSection("RateLimiting:Merchant"));
        services.Configure<AntifraudOptions>(section);
        services.AddSingleton<MerchantQuotas>();
        services.AddAntifraud(section);
        services.AddSingleton<GrpcClient>(stub);
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Retry_Preserves_Payment_And_Returns_The_Business_Denial()
    {
        var tries = 0;
        var stub = new Stub((request, options) =>
        {
            Assert.NotNull(options.Deadline);
            if (++tries == 1)
                throw new RpcException(new Status(StatusCode.Unavailable, "redis unavailable"));
            return Task.FromResult(new CheckPaymentReply
            {
                PaymentId = request.PaymentId, Decision = Decision.Deny, Score = 1,
                Reasons = { "velocity" }, ModelVersion = "rules-2",
            });
        });
        using var services = Services(stub);
        var result = await services.GetRequiredService<IAntifraud>().CheckAsync(Payment, TestContext.Current.CancellationToken);
        Assert.Equal(AntifraudOutcome.Deny, result.Outcome);
        Assert.Equal(new[] { "velocity" }, result.Reasons);
        Assert.Equal(2, stub.Requests.Count);
        Assert.Equal(stub.Requests[0], stub.Requests[1]);
        var request = stub.Requests[0];
        Assert.Equal(Payment.Id.ToString(), request.PaymentId);
        Assert.Equal(Payment.CreatedAt, request.CreatedAt.ToDateTimeOffset());
        Assert.Equal(1000d, request.QuotaPerSecond);
    }

    [Theory]
    [InlineData(StatusCode.DeadlineExceeded)]
    [InlineData(StatusCode.ResourceExhausted)]
    public async Task Exhausted_Retries_Leave_The_Decision_Unknown(StatusCode status)
    {
        var stub = new Stub((_, _) => throw new RpcException(new Status(status, "no decision")));
        using var services = Services(stub);
        var standard = Payment with { MerchantId = 1 };
        var result = await services.GetRequiredService<IAntifraud>().CheckAsync(standard, TestContext.Current.CancellationToken);
        Assert.Equal(AntifraudDecision.Unknown, result);
        Assert.Equal(2, stub.Requests.Count);
        Assert.False(stub.Requests[0].HasQuotaPerSecond);
    }

    [Fact]
    public async Task Open_Circuit_Stops_Grpc_Calls_And_Signals_Recovery_To_Pause()
    {
        var stub = new Stub((_, _) => throw new RpcException(new Status(StatusCode.Unavailable, "redis unavailable")));
        using var services = Services(stub);
        var resilience = services.GetRequiredService<IOptions<AntifraudOptions>>().Value.Resilience;
        var threshold = resilience.CircuitBreaker.MinimumThroughput;
        var attempts = 1 + resilience.Retry.MaxRetryAttempts;
        var ct = TestContext.Current.CancellationToken;
        var client = services.GetRequiredService<IAntifraud>();

        // The breaker counts individual attempts, including retries.
        for (var i = 0; i < threshold; i += attempts)
        {
            var result = await client.CheckAsync(Payment with { Id = Guid.NewGuid() }, ct);
            Assert.Equal(AntifraudOutcome.Unknown, result.Outcome);
        }
        Assert.Equal(threshold, stub.Requests.Count);

        // A new saga resolves a new client, but the circuit is shared across payments.
        var nextClient = services.GetRequiredService<IAntifraud>();
        var rejected = await nextClient.CheckAsync(Payment with { Id = Guid.NewGuid() }, ct);
        Assert.Equal(AntifraudOutcome.Unknown, rejected.Outcome);
        Assert.True(rejected.CircuitOpen);
        Assert.Equal(threshold, stub.Requests.Count);
    }

    [Theory]
    [InlineData("antifraud/checks")]
    [InlineData("ftp://antifraud:5401")]
    public void Invalid_GrpcAddress_Fails_At_Startup(string address)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Antifraud:Mode"] = "Grpc",
            ["Antifraud:GrpcAddress"] = address,
        }).Build();
        var services = new ServiceCollection();

        var error = Assert.Throws<InvalidOperationException>(() => services.AddAntifraud(config.GetSection("Antifraud")));
        Assert.Contains("Antifraud:GrpcAddress", error.Message);
    }

    [Fact]
    public async Task Invalid_Request_Is_Never_Retried_Or_Converted_To_Fail_Open()
    {
        var stub = new Stub((_, _) => throw new RpcException(new Status(StatusCode.InvalidArgument, "currency")));
        using var services = Services(stub);
        var client = services.GetRequiredService<IAntifraud>();
        var error = await Assert.ThrowsAsync<RpcException>(() => client.CheckAsync(Payment, TestContext.Current.CancellationToken));
        Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
        Assert.Single(stub.Requests);
    }
}
