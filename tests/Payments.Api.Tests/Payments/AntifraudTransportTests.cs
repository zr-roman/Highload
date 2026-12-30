using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Grpc.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;
using Testcontainers.Redis;

namespace Payments.Api.Tests.Payments;

[Collection("Postgres")]
public sealed class AntifraudTransportTests(PostgresFixture db)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly FakeBank bank = new();
    private readonly PaymentStore store = new(db.DataSource);

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Http_And_Grpc_Share_Decisions_And_Resume_The_Saga_After_Redis_Recovers(int channels)
    {
        await db.ResetAsync(Ct);
        var root = new DirectoryInfo(AppContext.BaseDirectory);

        while (!File.Exists(Path.Combine(root.FullName, "payments-platform.slnx")))
            root = root.Parent ?? throw new DirectoryNotFoundException("Cannot locate the payments repository");

        await using var image = new ImageFromDockerfileBuilder()
            .WithName($"highload-antifraud-test:{Guid.NewGuid():N}")
            .WithDockerfileDirectory(root.FullName)
            .WithDockerfile("src/antifraud-service/Dockerfile")
            .Build();

        await image.CreateAsync(Ct);
        await using var network = new NetworkBuilder().Build();
        await network.CreateAsync(Ct);

        await using var redis = new RedisBuilder("redis:7.4-alpine")
            .WithNetwork(network).WithNetworkAliases("redis").Build();

        await redis.StartAsync(Ct);

        await using var python = new ContainerBuilder(image)
            .WithNetwork(network)
            .WithEnvironment("ANTIFRAUD_REDIS_URL", "redis://redis:6379/0")
            .WithEnvironment("ANTIFRAUD_REDIS_TIMEOUT_MS", "500")
            .WithEnvironment("ANTIFRAUD_GRPC_BIND", "0.0.0.0:5401")
            .WithEnvironment("ANTIFRAUD_VELOCITY_LIMIT", "1")
            .WithPortBinding(8000, true).WithPortBinding(5401, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8000).ForPath("/healthz")))
            .Build();

        await python.StartAsync(Ct);

        await using var http = Services(python, AntifraudMode.Http);
        await using var grpc = Services(python, AntifraudMode.Grpc, channels);
        Assert.IsType<HttpAntifraud>(http.GetRequiredService<IAntifraud>());
        Assert.IsType<GrpcAntifraud>(grpc.GetRequiredService<IAntifraud>());
        await CheckTransport(http, grpc, redis, 101);
        await CheckTransport(grpc, http, redis, 201);
        Assert.Empty(bank.Unscripted);
    }

    private ServiceProvider Services(IContainer python, AntifraudMode mode, int channels = 1)
    {
        var config = new ConfigurationBuilder().SetBasePath(AppContext.BaseDirectory).AddJsonFile("appsettings.json")
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Antifraud:Mode"] = mode.ToString(),
                ["Antifraud:GrpcChannelCount"] = channels.ToString(System.Globalization.CultureInfo.InvariantCulture),
                ["Antifraud:BaseAddress"] = $"http://{python.Hostname}:{python.GetMappedPublicPort(8000)}/",
                ["Antifraud:GrpcAddress"] = $"http://{python.Hostname}:{python.GetMappedPublicPort(5401)}",
                // Allow for cold connections on CI. The Redis timeout must expire before the RPC.
                ["Antifraud:Resilience:AttemptTimeout:Timeout"] = "00:00:03",
                ["Antifraud:Resilience:TotalRequestTimeout:Timeout"] = "00:00:08",
                ["Antifraud:Resilience:CircuitBreaker:SamplingDuration"] = "00:00:30",
                ["Antifraud:FailOpenBelowAmount"] = "50000",
            }).Build();

        var section = config.GetSection("Antifraud");
        var services = new ServiceCollection();

        services.AddLogging().AddMetrics().AddSingleton(db.DataSource).AddSingleton(TimeProvider.System)
            .AddSingleton<IAcquirer>(bank).AddSingleton(store).AddSingleton<MerchantQuotas>()
            .AddSingleton<PaymentCompletion>().AddSingleton<PaymentsMetrics>().AddPaymentTransitions().AddTransient<PaymentSaga>();

        services.AddOptions<FeeOptions>();
        services.AddOptions<MerchantRateLimitOptions>();
        services.Configure<AntifraudOptions>(section);
        services.AddAntifraud(section);

        return services.BuildServiceProvider();
    }

    private async Task CheckTransport(ServiceProvider primary, ServiceProvider other, RedisContainer redis, long merchant)
    {
        var saga = primary.GetRequiredService<PaymentSaga>();
        var now = DateTimeOffset.UtcNow;
        var first = await Create(merchant, now);

        Assert.Equal(PaymentStatus.Captured, (await saga.RunAsync(first, Ct)).Status);

        // Remove the independent deduplication mark so re-evaluating the rules would increment the counter.
        var removed = await redis.ExecAsync(["redis-cli", "DEL", $"af:counted:{first.Id}"], Ct);
        Assert.Equal("1", removed.Stdout.Trim());
        var replay = await other.GetRequiredService<IAntifraud>().CheckAsync(first, Ct);
        Assert.Equal(AntifraudOutcome.Allow, replay.Outcome);
        var key = $"af:velocity:{merchant}:{now.ToUnixTimeSeconds() / 60}";
        var count = await redis.ExecAsync(["redis-cli", "GET", key], Ct);
        Assert.Equal("1", count.Stdout.Trim());

        var denied = await Create(merchant, now);
        bank.AnswerVoid(denied.Id, VoidOutcome.Voided);
        Assert.Equal(PaymentStatus.Voided, (await saga.RunAsync(denied, Ct)).Status);
        Assert.Equal(1, bank.VoidsFor(denied.Id));

        var pending = await Create(merchant + 1, now);

        await redis.PauseAsync(Ct);

        try
        {
            Assert.Equal(PaymentStatus.Authorized, (await saga.RunAsync(pending, Ct)).Status);
        }
        finally
        {
            await redis.UnpauseAsync(CancellationToken.None);
        }

        var saved = await store.FindByIdAsync(pending.Id, Ct);

        Assert.NotNull(saved);
        Assert.Equal(PaymentStatus.Authorized, saved.Status);
        Assert.Equal(PaymentStatus.Captured, (await saga.ContinueAsync(saved, Ct)).Payment.Status);

        // A small payment would fail open if a validation error were mapped to Unknown.
        var invalid = (await Create(merchant + 2, now, 100)) with { Currency = "XX" };
        if (primary.GetRequiredService<IAntifraud>() is GrpcAntifraud)
        {
            var error = await Assert.ThrowsAsync<RpcException>(() => saga.RunAsync(invalid, Ct));
            Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
        }
        else
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => saga.RunAsync(invalid, Ct));
            Assert.Contains("currency", error.Message);
        }

        Assert.Equal("authorized", await db.GetStatusAsync(invalid.Id, Ct));
    }

    private async Task<Payment> Create(long merchant, DateTimeOffset now, long amount = 150000)
    {
        var payment = new Payment(Guid.CreateVersion7(), merchant, Guid.NewGuid().ToString(), "test",
            amount, "RUB", null, PaymentStatus.Created, now);

        Assert.NotNull(await store.TryInsertAsync(payment, Ct));

        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);

        return payment;
    }
}
