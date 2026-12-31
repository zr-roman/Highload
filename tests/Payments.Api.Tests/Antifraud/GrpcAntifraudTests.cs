using System.Globalization;
using Grpc.Core;
using Grpc.Net.ClientFactory;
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
    private static readonly string[] ExpectedReasons = ["velocity"];

    private static readonly Payment Payment = new(Guid.NewGuid(), 42, "key", "hash", 150000, "RUB", null,
        PaymentStatus.Authorized, DateTimeOffset.Parse("2026-11-21T12:00:00+03:00", CultureInfo.InvariantCulture));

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

    private sealed class StubFactory(Stub[] clients) : GrpcClientFactory
    {
        public override TClient CreateClient<TClient>(string name) =>
            (TClient)(object)clients[int.Parse(name["antifraud-channel-".Length..], CultureInfo.InvariantCulture)];
    }

    private static ServiceProvider Services(Stub stub, IEnumerable<KeyValuePair<string, string?>>? overrides = null, Stub[]? pool = null)
    {
        var config = new ConfigurationBuilder().SetBasePath(AppContext.BaseDirectory).AddJsonFile("appsettings.json")
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Antifraud:Mode"] = "Grpc",
                ["Antifraud:Resilience:TotalRequestTimeout:Timeout"] = "00:00:03",
                ["RateLimiting:Merchant:Overrides:42:TokensPerSecond"] = "1000",
                ["RateLimiting:Merchant:Overrides:42:Burst"] = "2000",
            })
            .AddInMemoryCollection(overrides ?? [])
            .Build();

        var section = config.GetSection("Antifraud");
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<MerchantRateLimitOptions>(config.GetSection("RateLimiting:Merchant"));
        services.Configure<AntifraudOptions>(section);
        services.AddSingleton<MerchantQuotas>();
        services.AddAntifraud(section);
        services.AddSingleton<GrpcClient>(stub);
        if (pool is not null) services.AddSingleton<GrpcClientFactory>(new StubFactory(pool));
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Channels_Rotate_Per_Check_And_Retries_Stay_On_The_Same_Channel()
    {
        var attempts = new int[4];
        var stubs = Enumerable.Range(0, 4).Select(i => new Stub((request, _) =>
        {
            if (++attempts[i] == 1) throw new RpcException(new Status(StatusCode.Unavailable, "retry"));
            return Task.FromResult(new CheckPaymentReply { PaymentId = request.PaymentId, Decision = Decision.Allow });
        })).ToArray();
        using var services = Services(stubs[0], new Dictionary<string, string?> { ["Antifraud:GrpcChannelCount"] = "4" }, stubs);
        var client = services.GetRequiredService<IAntifraud>();
        for (var i = 0; i < 4; i++)
            Assert.Equal(AntifraudOutcome.Allow, (await client.CheckAsync(Payment, TestContext.Current.CancellationToken)).Outcome);
        Assert.All(stubs, stub => Assert.Equal(2, stub.Requests.Count));
    }

    [Fact]
    public void Named_Clients_Are_Created_Once_And_Reused_In_Round_Robin_Order()
    {
        var stub = new Stub((_, _) => throw new InvalidOperationException());
        using var services = Services(stub, new Dictionary<string, string?> { ["Antifraud:GrpcChannelCount"] = "4" });
        var pool = services.GetRequiredService<GrpcAntifraudClients>();
        var clients = Enumerable.Range(0, 4).Select(_ => pool.Next()).ToArray();
        Assert.Equal(4, clients.Distinct().Count());
        foreach (var client in clients) Assert.Same(client, pool.Next());
    }

    [Fact]
    public async Task Breaker_Is_Shared_Across_Channels()
    {
        var stubs = Enumerable.Range(0, 4).Select(_ => new Stub((_, _) =>
            throw new RpcException(new Status(StatusCode.Unavailable, "down")))).ToArray();
        using var services = Services(stubs[0], new Dictionary<string, string?> { ["Antifraud:GrpcChannelCount"] = "4" }, stubs);
        var client = services.GetRequiredService<IAntifraud>();
        var limit = services.GetRequiredService<IOptions<AntifraudOptions>>().Value.Resilience.CircuitBreaker.MinimumThroughput;
        AntifraudDecision? result = null;
        for (var i = 0; i < limit + 2 && result?.CircuitOpen != true; i++)
            result = await client.CheckAsync(Payment, TestContext.Current.CancellationToken);
        Assert.NotNull(result);
        Assert.True(result.CircuitOpen);
        var sent = stubs.Sum(s => s.Requests.Count);
        Assert.True((await client.CheckAsync(Payment, TestContext.Current.CancellationToken)).CircuitOpen);
        Assert.Equal(sent, stubs.Sum(s => s.Requests.Count));
        Assert.True(stubs.Count(s => s.Requests.Count > 0) > 1);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("33")]
    public void Invalid_Channel_Count_Stops_Startup(string count)
    {
        var stub = new Stub((_, _) => throw new InvalidOperationException());
        var error = Assert.Throws<InvalidOperationException>(() =>
            Services(stub, new Dictionary<string, string?> { ["Antifraud:GrpcChannelCount"] = count }).Dispose());
        Assert.Contains("Antifraud:GrpcChannelCount", error.Message);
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
                PaymentId = request.PaymentId,
                Decision = Decision.Deny,
                Score = 1,
                Reasons = { "velocity" },
                ModelVersion = "rules-2",
            });
        });

        using var services = Services(stub);
        var result = await services.GetRequiredService<IAntifraud>().CheckAsync(Payment, TestContext.Current.CancellationToken);
        Assert.Equal(AntifraudOutcome.Deny, result.Outcome);
        Assert.Equal(ExpectedReasons, result.Reasons);
        Assert.Equal(2, stub.Requests.Count);
        Assert.Equal(stub.Requests[0], stub.Requests[1]);
        var request = stub.Requests[0];
        Assert.Equal(Payment.Id.ToString(), request.PaymentId);
        Assert.Equal(Payment.CreatedAt, request.CreatedAt.ToDateTimeOffset());
        Assert.Equal(1000d, request.QuotaPerSecond);
        Assert.Equal(2000, request.QuotaBurst);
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
        Assert.False(stub.Requests[0].HasQuotaBurst);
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

    [Fact]
    public async Task Reply_For_Another_Payment_Is_A_Contract_Violation()
    {
        var stub = new Stub((_, _) => Task.FromResult(new CheckPaymentReply
        {
            PaymentId = Guid.NewGuid().ToString(),
            Decision = Decision.Allow,
        }));
        using var services = Services(stub);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            services.GetRequiredService<IAntifraud>().CheckAsync(Payment, TestContext.Current.CancellationToken));
        Assert.Single(stub.Requests);
    }

    [Fact]
    public async Task Unspecified_Decision_Is_A_Contract_Violation()
    {
        var stub = new Stub((request, _) => Task.FromResult(new CheckPaymentReply { PaymentId = request.PaymentId }));
        using var services = Services(stub);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            services.GetRequiredService<IAntifraud>().CheckAsync(Payment, TestContext.Current.CancellationToken));
        Assert.Single(stub.Requests);
    }

    [Fact]
    public void Nonpositive_Grpc_Attempt_Timeout_Stops_Startup()
    {
        var stub = new Stub((_, _) => throw new InvalidOperationException());
        var error = Assert.Throws<InvalidOperationException>(() => Services(stub,
            new Dictionary<string, string?> { ["Antifraud:Resilience:AttemptTimeout:Timeout"] = "00:00:00" }).Dispose());
        Assert.Contains("Antifraud:Resilience:AttemptTimeout:Timeout", error.Message);
    }

    [Fact]
    public async Task Open_Circuit_Of_Antifraud_Stops_Calling_It_And_Is_Reported_In_The_Decision()
    {
        var ct = TestContext.Current.CancellationToken;
        var healthy = false;
        var stub = new Stub((request, _) => healthy
            ? Task.FromResult(new CheckPaymentReply { PaymentId = request.PaymentId, Decision = Decision.Allow, ModelVersion = "rules-2" })
            : throw new RpcException(new Status(StatusCode.Unavailable, "redis unavailable")));
        using var services = Services(stub);
        var resilience = services.GetRequiredService<IOptions<AntifraudOptions>>().Value.Resilience;
        var attempts = resilience.Retry.MaxRetryAttempts + 1;
        var minimumThroughput = resilience.CircuitBreaker.MinimumThroughput;
        var client = services.GetRequiredService<IAntifraud>();

        // Each failing check makes `attempts` attempts, and the breaker counts attempts: these checks make enough of
        // them to open it. No clock is moved: the circuit opens on the count, and BreakDuration only decides when it
        // would close again.
        var calls = minimumThroughput / attempts + 1;
        for (var i = 0; i < calls; i++)
            Assert.Equal(AntifraudOutcome.Unknown, (await client.CheckAsync(Payment, ct)).Outcome);

        // Open circuit: antifraud answers again, but the check fails fast with Unknown and does not reach it. The
        // decision says so, because recovery pauses on it instead of asking every stale payment in turn.
        healthy = true;
        var rejected = await client.CheckAsync(Payment, ct);
        Assert.Equal(AntifraudOutcome.Unknown, rejected.Outcome);
        Assert.True(rejected.CircuitOpen);
        Assert.Equal(minimumThroughput, stub.Requests.Count);
    }

    // Program.cs registers the antifraud with this same AddAntifraud, so a throw here is a service that does not start.
    [Theory]
    [InlineData("antifraud:5401")]        // no scheme: .NET reads "antifraud" as the scheme
    [InlineData("ftp://antifraud:5401")]  // absolute, but not HTTP
    [InlineData("antifraud/check")]       // not absolute
    public void Grpc_Address_That_Is_Not_Absolute_Http_Stops_The_Start(string address)
    {
        var stub = new Stub((_, _) => throw new InvalidOperationException("the start must fail before any call"));
        var error = Assert.Throws<InvalidOperationException>(() =>
            Services(stub, new Dictionary<string, string?> { ["Antifraud:GrpcAddress"] = address }).Dispose());
        Assert.Contains("Antifraud:GrpcAddress must be an absolute HTTP or HTTPS URI", error.Message);
    }
}
