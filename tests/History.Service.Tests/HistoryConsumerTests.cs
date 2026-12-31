using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using Contracts;
using History.Service.Consuming;
using History.Service.History;
using History.Service.Tests.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using Payments.Api.Tests.Infrastructure;

namespace History.Service.Tests;

/// <summary>
/// The consumer of the history on a real Kafka and a real MongoDB: every event becomes one document, the offsets are
/// committed after MongoDB has the batch and not before, and a MongoDB that stops answering holds the history back
/// without losing any of it.
/// </summary>
[Collection("Consumer")]
public sealed class HistoryConsumerTests(ConsumerFixture platform)
{
    private static readonly TimeSpan CatchUp = TimeSpan.FromSeconds(30);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Every_Event_Becomes_One_Document_And_The_Offsets_Are_Committed()
    {
        var group = $"history_{Guid.NewGuid():N}";
        var store = platform.Mongo.NewStore(out _);
        await using var consumer = await StartAsync(store, group);

        var captured = Enumerable.Range(0, 20).Select(_ => Captured()).ToList();
        var voided = Enumerable.Range(0, 5).Select(_ => Finalized(PaymentFinalStatus.Voided)).ToList();
        using (var producer = platform.Kafka.NewProducer())
        {
            foreach (var payment in captured)
                await ProduceAsync(producer, payment);
            foreach (var payment in voided)
                await ProduceAsync(producer, payment);
            await ProduceAsync(producer, captured[0]);                       // a repeat, as after a crash of the relay
            await producer.ProduceAsync(Topics.PaymentsFinalized, new Message<string, string> { Key = "42", Value = "not json" }, Ct);
        }

        var ids = captured.Select(p => p.PaymentId).Concat(voided.Select(p => p.PaymentId)).ToHashSet();
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, ids) == ids.Count, CatchUp);
        await Eventually.WaitUntilAsync(async () => await platform.Kafka.UncommittedAsync(group) == 0, CatchUp);

        Assert.Equal(ids.Count, await CountAsync(store, ids));                   // the repeat wrote no second document
    }

    [Fact]
    public async Task Invalid_Event_Does_Not_Block_Valid_History_Documents()
    {
        var group = $"history_{Guid.NewGuid():N}";
        var store = platform.Mongo.NewStore(out _);
        await using var consumer = await StartAsync(store, group);

        // One merchant, so one key: the valid events share a partition with the wrong ones before and after them.
        PaymentCaptured[] captured = [Captured() with { MerchantId = 42 }, Captured() with { MerchantId = 42 }];
        PaymentFinalized[] voided = [Finalized(PaymentFinalStatus.Voided) with { MerchantId = 42 }, Finalized(PaymentFinalStatus.Voided) with { MerchantId = 42 }];
        var withoutCurrency = Captured() with { MerchantId = 42, Currency = null! };
        var feeOverAmount = Captured() with { MerchantId = 42, Fee = 160_000 };
        var withoutStatus = Finalized(null!) with { MerchantId = 42 };

        using (var producer = platform.Kafka.NewProducer())
        {
            await ProduceAsync(producer, captured[0]);
            await ProduceAsync(producer, withoutCurrency);
            await ProduceAsync(producer, feeOverAmount);
            await ProduceAsync(producer, captured[1]);
            await ProduceAsync(producer, voided[0]);
            await ProduceAsync(producer, withoutStatus);
            await ProduceAsync(producer, voided[1]);
        }

        var valid = captured.Select(p => p.PaymentId).Concat(voided.Select(p => p.PaymentId)).ToHashSet();
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, valid) == valid.Count, CatchUp);
        await Eventually.WaitUntilAsync(async () => await platform.Kafka.UncommittedAsync(group) == 0, CatchUp);

        Assert.Equal(0, await CountAsync(store, [withoutCurrency.PaymentId, feeOverAmount.PaymentId, withoutStatus.PaymentId]));
        Assert.Equal(0, consumer.FailedWrites);                                  // skipped, not repeated
    }

    [Fact]
    public async Task While_MongoDB_Does_Not_Answer_Nothing_Is_Committed_And_The_Batch_Is_Written_After()
    {
        var group = $"history_{Guid.NewGuid():N}";
        var store = platform.Mongo.NewStore(out _, TimeSpan.FromSeconds(2));
        await using var consumer = await StartAsync(store, group);

        // An empty topic can have zero lag before the consumer has even joined its group.
        var first = Captured();
        using (var producer = platform.Kafka.NewProducer())
            await ProduceAsync(producer, first);
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, [first.PaymentId]) == 1, CatchUp);
        await Eventually.WaitUntilAsync(async () => await platform.Kafka.UncommittedAsync(group) == 0, CatchUp);

        var payments = Enumerable.Range(0, 10).Select(_ => Captured()).ToList();
        await platform.Mongo.PauseAsync();
        try
        {
            using (var producer = platform.Kafka.NewProducer())
                foreach (var payment in payments)
                    await ProduceAsync(producer, payment);

            // Several failed writes, a second or two each: the offsets stay where they were.
            await Task.Delay(TimeSpan.FromSeconds(8), Ct);
            Assert.Equal(payments.Count, await platform.Kafka.UncommittedAsync(group));
        }
        finally
        {
            await platform.Mongo.UnpauseAsync();
        }

        var ids = payments.Select(p => p.PaymentId).ToHashSet();
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, ids) == ids.Count, CatchUp);
        await Eventually.WaitUntilAsync(async () => await platform.Kafka.UncommittedAsync(group) == 0, CatchUp);
    }

    [Theory]
    [InlineData(false)]     // the member comes while MongoDB does not answer: the partitions leave the history and come back
    [InlineData(true)]      // it is there before: the history gets partitions it has never had
    public async Task Partitions_That_Change_Hands_While_MongoDB_Does_Not_Answer_Are_Read_After(bool joinsBefore)
    {
        var group = $"history_{Guid.NewGuid():N}";
        var store = platform.Mongo.NewStore(out _, TimeSpan.FromSeconds(2));
        await using var consumer = await StartAsync(store, group);
        using var producer = platform.Kafka.NewProducer();

        var first = Captured();
        await ProduceAsync(producer, first);
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, [first.PaymentId]) == 1, CatchUp);

        var payments = Enumerable.Range(0, 100).Select(_ => Captured()).ToList();
        var other = joinsBefore ? await platform.Kafka.JoinAsync(group, Ct) : null;
        await platform.Mongo.PauseAsync();
        try
        {
            foreach (var payment in payments)
                await ProduceAsync(producer, payment);
            await Eventually.WaitUntilAsync(() => consumer.FailedWrites > 0, CatchUp);

            // The member leaves, and the history has all the partitions again.
            using (other ??= await platform.Kafka.JoinAsync(group, Ct))
                other.Close();
            var failed = consumer.FailedWrites;
            await Eventually.WaitUntilAsync(() => consumer.FailedWrites > failed, CatchUp);
        }
        finally
        {
            await platform.Mongo.UnpauseAsync();
        }

        payments.Add(Captured());
        await ProduceAsync(producer, payments[^1]);

        var ids = payments.Select(p => p.PaymentId).ToHashSet();
        await Eventually.WaitUntilAsync(async () => await CountAsync(store, ids) == ids.Count, CatchUp);
        await Eventually.WaitUntilAsync(async () => await platform.Kafka.UncommittedAsync(group) == 0, CatchUp);
    }

    private async Task<RunningConsumer> StartAsync(HistoryStore store, string group)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Kafka"] = platform.Kafka.BootstrapServers,
                ["Consumer:GroupId"] = group,
                ["Consumer:MaxBatchDelayMs"] = "20",
                ["Consumer:RetryDelayMs"] = "200",
            })
            .Build();
        var logger = new FailureCounter();

        // As Program.cs has it, but the store is on a database of its own, and the logger counts the failed writes.
        var services = new ServiceCollection()
            .AddMetrics()
            .AddSingleton<IConfiguration>(configuration)
            .AddSingleton<ILogger<HistoryConsumer>>(logger)
            .AddSingleton(store)
            .AddHistoryConsumer(configuration.GetSection("Consumer"))
            .BuildServiceProvider();
        var consumer = services.GetServices<IHostedService>().OfType<HistoryConsumer>().Single();

        await store.EnsureIndexesAsync(Ct);
        await consumer.StartAsync(Ct);
        return new RunningConsumer(consumer, services, logger);
    }

    private static async Task<long> CountAsync(HistoryStore store, IEnumerable<Guid> ids)
    {
        var filter = Builders<BsonDocument>.Filter.In("_id", ids.Select(id => new BsonBinaryData(id, GuidRepresentation.Standard)));
        return await store.Payments.CountDocumentsAsync(filter, cancellationToken: Ct);
    }

    private static Task<DeliveryResult<string, string>> ProduceAsync(IProducer<string, string> producer, PaymentCaptured payment) =>
        producer.ProduceAsync(Topics.PaymentsCaptured, new Message<string, string>
        {
            Key = payment.MerchantId.ToString(CultureInfo.InvariantCulture),
            Value = JsonSerializer.Serialize(payment, ContractsJson.Default.PaymentCaptured),
        }, Ct);

    private static Task<DeliveryResult<string, string>> ProduceAsync(IProducer<string, string> producer, PaymentFinalized payment) =>
        producer.ProduceAsync(Topics.PaymentsFinalized, new Message<string, string>
        {
            Key = payment.MerchantId.ToString(CultureInfo.InvariantCulture),
            Value = JsonSerializer.Serialize(payment, ContractsJson.Default.PaymentFinalized),
        }, Ct);

    private static PaymentCaptured Captured() =>
        new(Guid.CreateVersion7(), Random.Shared.Next(1, 50), 150_000, 3_000, "RUB", DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddSeconds(-1));

    private static PaymentFinalized Finalized(string status) =>
        new(Guid.CreateVersion7(), Random.Shared.Next(1, 50), 150_000, "RUB", status, DateTimeOffset.UtcNow.AddSeconds(-1), DateTimeOffset.UtcNow);

    private sealed class RunningConsumer(HistoryConsumer consumer, ServiceProvider services, FailureCounter logger) : IAsyncDisposable
    {
        /// <summary>How many times a batch did not get into MongoDB.</summary>
        public int FailedWrites => logger.Count;

        public async ValueTask DisposeAsync()
        {
            await consumer.StopAsync(CancellationToken.None);
            await services.DisposeAsync();
        }
    }

    private sealed class FailureCounter : ILogger<HistoryConsumer>
    {
        private int count;

        public int Count => Volatile.Read(ref count);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Id == 1007) // WriteFailed
                Interlocked.Increment(ref count);
        }
    }
}
