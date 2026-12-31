using System.Collections.Concurrent;
using System.Reflection;
using Confluent.Kafka;
using Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Database;
using Payments.Api.Outbox;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Outbox;

/// <summary>The relay publishes only while its session holds the leader lock. The producer is a fake: no Kafka here.</summary>
[Collection("Postgres")]
public sealed class OutboxRelayLeadershipTests(PostgresFixture db) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Relay_That_Lost_Its_Lock_Publishes_Nothing_Until_It_Leads_Again()
    {
        await using var dataSource = NpgsqlDataSource.Create(db.ConnectionString);
        await using var services = new ServiceCollection().AddMetrics().AddFakeLogging().AddSingleton<TimeProvider>(TimeProvider.System)
            .AddSingleton<PaymentsMetrics>().BuildServiceProvider();
        var producer = DispatchProxy.Create<IProducer<string, string>, RecordingProducer>();
        var published = ((RecordingProducer)(object)producer).Keys;
        var logs = services.GetFakeLogCollector();
        using var metrics = new BackgroundMetricsProbe(services.GetRequiredService<System.Diagnostics.Metrics.IMeterFactory>());
        using var relay = new OutboxRelay(dataSource, producer, Options.Create(new OutboxOptions()),
            services.GetRequiredService<PaymentsMetrics>(),
            services.GetRequiredService<Microsoft.Extensions.Logging.ILogger<OutboxRelay>>());

        await relay.StartAsync(Ct);
        try
        {
            // The first batch may fail on the check of the topics, which the fake has no broker for: the relay tries again.
            await AddMessageAsync("before");
            await Eventually.WaitUntilAsync(() => published.Contains("before"));
            await Eventually.WaitUntilAsync(() => metrics.Read("outbox") is (1, 0, > 0));
            var before = metrics.Read("outbox").LastSuccess;

            await using (await RivalLeader.OustAsync(db, AdvisoryLockKeys.OutboxRelay, Ct))
            {
                await Eventually.WaitUntilAsync(() => logs.GetSnapshot().Any(r =>
                    r.Message.StartsWith("Outbox Relay lost its leadership", StringComparison.Ordinal)));
                await AddMessageAsync("meanwhile");
                await Eventually.WaitUntilAsync(() => metrics.Read("outbox") == (0, 1L, 0L));

                // Longer than the longest pause of an idle relay, 1 s.
                await Task.Delay(TimeSpan.FromSeconds(1.5), Ct);
                Assert.DoesNotContain("meanwhile", published);
                Assert.Equal((0, 1L, 0L), metrics.Read("outbox"));
                Assert.Equal((0, 0L, 0L), metrics.Read("recovery"));
            }

            await Eventually.WaitUntilAsync(() => published.Contains("meanwhile"), TimeSpan.FromSeconds(20));
            await Eventually.WaitUntilAsync(() => metrics.Read("outbox") is (1, 1, var last) && last > before);
        }
        finally
        {
            await relay.StopAsync(CancellationToken.None);
        }
        Assert.Equal((0, 1L, 0L), metrics.Read("outbox"));
        Assert.Equal((0, 0L, 0L), metrics.Read("recovery"));
    }

    private async Task AddMessageAsync(string key)
    {
        await using var command = db.DataSource.CreateCommand("INSERT INTO outbox (topic, message_key, payload) VALUES ($1, $2, '{}')");
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Topics.PaymentsCaptured });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = key });
        await command.ExecuteNonQueryAsync(Ct);
    }

    /// <summary>Accepts every message and remembers its key; the other members of the interface are not used.</summary>
    public class RecordingProducer : DispatchProxy
    {
        public ConcurrentQueue<string> Keys { get; } = new();

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name != nameof(IProducer<string, string>.ProduceAsync))
                throw new InvalidOperationException($"The fake producer has no {targetMethod?.Name}");

            Keys.Enqueue(((Message<string, string>)args![1]!).Key);
            return Task.FromResult(new DeliveryResult<string, string>());
        }
    }
}
