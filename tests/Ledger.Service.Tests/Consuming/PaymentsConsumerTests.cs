using System.Diagnostics.Metrics;
using Confluent.Kafka;
using Contracts;
using Ledger.Service.Consuming;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Ledger.Service.Tests.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Tests.Infrastructure;

namespace Ledger.Service.Tests.Consuming;

/// <summary>
/// The consumer on a real Kafka and a real PostgreSQL: the partitions are written side by side, an offset follows its
/// payments and never the other way round, and a partition can go and come back in the middle of a write.
/// </summary>
[Collection("Consumer")]
public sealed class PaymentsConsumerTests(KafkaFixture kafka, PostgresFixture db) : IAsyncLifetime
{
    private static readonly TimeSpan CatchUp = TimeSpan.FromSeconds(30);

    /// <summary>A partition is paused at 20 messages.</summary>
    private static readonly Dictionary<string, string?> SmallLimit = new()
    {
        ["Consumer:BatchSize"] = "10",
        ["Consumer:MaxUnwrittenPerPartition"] = "20",
        ["Consumer:MaxUnwritten"] = "160",
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Partition_Stuck_In_The_Database_Holds_Up_Nobody_But_Itself()
    {
        // Another transaction has the clearing account of partition 0: whatever the partition writes waits for it.
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await other.BeginTransactionAsync(Ct);
        await using (var insert = new NpgsqlCommand("INSERT INTO accounts (id, balance) VALUES ('clearing:p0', 0)", other, transaction))
            await insert.ExecuteNonQueryAsync(Ct);

        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new()
        {
            ["Consumer:BatchSize"] = "10",
            ["Consumer:MaxUnwrittenPerPartition"] = "50",
            ["Consumer:MaxUnwritten"] = "400",
        });

        // 1. Partition 0 comes first, with more than an instance keeps of it in memory.
        var stuck = await kafka.SendAsync(partition: 0, count: 200);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition: 0, value: 50);

        // 2. The payments of the others come after it and are booked and committed all the same.
        foreach (var partition in Enumerable.Range(1, 7))
            await kafka.SendAsync(partition, count: 30);
        await Eventually.WaitUntilAsync(async () => (await kafka.UncommittedAsync(group)).Sum() == stuck.Length, CatchUp);
        Assert.Equal(7 * 30, await db.CountProcessedPaymentsAsync(Ct));

        // Partition 0 waits all the while: the others did not have to wait until its statement timed out.
        Assert.Empty(service.Ledger.Failed);

        // 3. Partition 0 has written nothing, committed nothing and taken no more memory. It is not read, but its lag is
        //    the true one: more payments come, and the gauge has them.
        Assert.Equal(stuck.Length, (await kafka.UncommittedAsync(group))[0]);
        stuck = [.. stuck, .. await kafka.SendAsync(partition: 0, count: 100)];
        await service.WaitForGaugeAsync("ledger.consumer.lag", partition: 0, value: stuck.Length);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition: 0, value: 50);

        // 4. The account is free: the partition catches up, in its order, with nothing lost and nothing booked twice.
        await transaction.RollbackAsync(Ct);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(stuck, service.Ledger.WrittenOf(0));
        Assert.Equal(7 * 30 + stuck.Length, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * (7 * 30 + stuck.Length), await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Payments_Whose_Offsets_Kafka_Did_Not_Get_Are_Read_Again_And_Booked_Once()
    {
        var group = await kafka.NewGroupAsync();
        foreach (var partition in Enumerable.Range(0, 8))
            await kafka.SendAsync(partition, count: 25);

        // 1. The payments are in the ledger, their offsets are not in Kafka.
        await using (var first = Start(group, failsCommits: true))
        {
            await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 200, CatchUp);
            await Eventually.WaitUntilAsync(() => Enumerable.Range(0, 8).All(partition => first.Kafka.CommitsOf(partition).Count > 0));
        }

        Assert.Equal(200, (await kafka.UncommittedAsync(group)).Sum());
        var accounts = await db.AccountsAsync(Ct);

        // 2. So the next instance reads all of them again, and processed_payments skips every one.
        await using var second = Start(group);
        await second.WaitUntilCommittedAsync();

        Assert.Equal(200, second.Total("ledger.payments.duplicates"));
        Assert.Equal(0, second.Total("ledger.payments.applied"));
        Assert.Equal(3 * 200, await db.CountPostingsAsync(Ct));
        Assert.Equal(accounts, await db.AccountsAsync(Ct));
    }

    [Fact]
    public async Task Offset_That_Failed_To_Be_Committed_Gets_There_Without_New_Payments()
    {
        const int partition = 2;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, failsCommits: true);

        await kafka.SendAsync(partition, count: 5);
        await Eventually.WaitUntilAsync(() => service.Kafka.CommitsOf(partition).Count > 0, CatchUp);
        Assert.Equal(5, (await kafka.UncommittedAsync(group)).Sum());

        service.Kafka.FailsCommits = false;
        await service.WaitUntilCommittedAsync();
    }

    [Fact]
    public async Task Writer_That_Finishes_After_Its_Partition_Left_And_Came_Back_Does_Not_Touch_The_Offset()
    {
        const int partition = 3;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        // 1. The first payments of the partition are on their way to the database, for long.
        var late = service.Ledger.Hold(partition);
        await kafka.SendAsync(partition, count: 5);
        await late.Reached.WaitAsync(CatchUp, Ct);

        // 2. Meanwhile the partition is revoked and given back. Its new writer reads the same payments again, and more,
        //    and writes them.
        await kafka.JoinAndLeaveAsync(group, Ct);
        await kafka.SendAsync(partition, count: 5);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(10, await db.CountProcessedPaymentsAsync(Ct));
        var offsets = service.Kafka.CommitsOf(partition);

        // 3. The old one gets through at last. Its payments are booked already, and its offset is behind the committed one.
        late.Release();
        await Eventually.WaitUntilAsync(() => service.Ledger.WrittenOf(partition).Count == 15);
        await kafka.SendAsync(partition, count: 1);
        await service.WaitUntilCommittedAsync();

        // The consumer has given Kafka one more offset since, the new writer's.
        Assert.Equal([.. offsets, offsets[^1] + 1], service.Kafka.CommitsOf(partition));
        Assert.Equal(11, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * 11, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Partition_That_Leaves_Again_And_Again_While_Its_Writes_Are_Stuck_Loses_Nothing()
    {
        const int partition = 4;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        // Whoever gets the partition gets as far as the database and is stuck there. A rebalance may give it away twice.
        var stuck = Enumerable.Range(0, 20).Select(_ => service.Ledger.Hold(partition)).ToList();
        var payments = await kafka.SendAsync(partition, count: 20);
        for (var owners = 1; owners <= 3; owners++)
        {
            await Eventually.WaitUntilAsync(() => service.Ledger.Attempts.Count >= owners, CatchUp);
            await kafka.JoinAndLeaveAsync(group, Ct);
        }

        // The database is free, and the late ones are written with the last one, in no particular order.
        foreach (var late in Enumerable.Reverse(stuck))
            late.Release();
        await service.WaitUntilCommittedAsync();
        await Eventually.WaitUntilAsync(() => service.Ledger.Attempts.Count == service.Ledger.Written.Count, CatchUp);

        var offsets = service.Kafka.CommitsOf(partition);
        Assert.Equal(offsets.Order(), offsets);
        Assert.Equal(payments.Length, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * payments.Length, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Commit_That_Hangs_Stops_The_Reading_But_Not_The_Writes_And_Reading_Goes_On_After_It()
    {
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        // 1. Partition 1 has its payments read and on their way to the database when the commit of partition 0 hangs.
        var onTheWay = service.Ledger.Hold(partition: 1);
        await kafka.SendAsync(partition: 1, count: 5);
        await onTheWay.Reached.WaitAsync(CatchUp, Ct);
        var commit = service.Kafka.HoldCommits();
        await kafka.SendAsync(partition: 0, count: 5);
        await commit.Reached.WaitAsync(CatchUp, Ct);

        // 2. What has been read is written.
        onTheWay.Release();
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 10, CatchUp);

        // 3. What comes now waits for the commit, and no longer than that.
        await kafka.SendAsync(partition: 2, count: 5);
        await Task.Delay(500, Ct);
        Assert.Equal(10, await db.CountProcessedPaymentsAsync(Ct));

        commit.Release();
        await service.WaitUntilCommittedAsync();
        Assert.Equal(15, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Partition_That_Was_Paused_When_It_Left_Is_Read_When_It_Comes_Back()
    {
        const int partition = 5;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);

        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await held.Reached.WaitAsync(CatchUp, Ct);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition, value: 20);

        // The Kafka client keeps the pause of a partition that comes back: without a resume nobody would read it again.
        await kafka.JoinAndLeaveAsync(group, Ct);
        held.Release();

        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments.Length, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Instance_Keeps_No_More_In_Memory_Than_It_May_When_All_Its_Partitions_Are_Stuck()
    {
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new()
        {
            ["Consumer:BatchSize"] = "5",
            ["Consumer:MaxUnwrittenPerPartition"] = "50",
            ["Consumer:MaxUnwritten"] = "80",
        });
        var partitions = Enumerable.Range(0, 8).ToList();
        var held = partitions.Select(partition => service.Ledger.Hold(partition)).ToList();

        // A partition alone may keep 50. Eight share the 80 of the instance, and each is paused at 10.
        foreach (var partition in partitions)
            await kafka.SendAsync(partition, count: 60);
        foreach (var partition in partitions)
            await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition, value: 10);

        // It stays so, although there is more to read.
        await Task.Delay(1500, Ct);
        Assert.Equal(80, partitions.Sum(partition => service.Gauge("ledger.consumer.unwritten", partition)));

        held.ForEach(batch => batch.Release());
        await service.WaitUntilCommittedAsync();
        Assert.Equal(8 * 60, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Lag_That_Cannot_Be_Asked_For_Does_Not_Stop_The_Payments()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);
        service.Ends.Error = new InvalidOperationException("Not an error of Kafka.");

        // 1. The partition is paused, so its end is asked for, and what comes back is an error nobody has thought of.
        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await Eventually.WaitUntilAsync(() => service.Ends.Asked >= 2, CatchUp);

        // 2. The payments are read on, and when Kafka answers again the lag is the true one.
        await kafka.SendAsync(partition: 0, count: 5);
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 5, CatchUp);
        service.Ends.Error = null;
        payments = [.. payments, .. await kafka.SendAsync(partition, count: 100)];
        await service.WaitForGaugeAsync("ledger.consumer.lag", partition, value: payments.Length);

        held.Release();
        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments, service.Ledger.WrittenOf(partition));
    }

    [Fact]
    public async Task Partition_May_Leave_And_Come_Back_While_Kafka_Is_Being_Asked_For_Its_End()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);

        var question = service.Ends.Hold();
        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await question.Reached.WaitAsync(CatchUp, Ct);

        // The rebalance does not wait for the answer, nor do the payments. The answer finds a partition that is read again.
        await kafka.JoinAndLeaveAsync(group, Ct);
        held.Release();
        await service.WaitUntilCommittedAsync();
        question.Release();

        await service.WaitForGaugeAsync("ledger.consumer.lag", partition, value: 0);
        Assert.Equal(payments.Length, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Service_Stopped_While_Kafka_Is_Being_Asked_For_An_End_Commits_What_It_Has_Written()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);

        // 1. The partition is stuck and paused, and its end is being asked for.
        var question = service.Ends.Hold();
        service.Ledger.Hold(partition);
        await kafka.SendAsync(partition, count: 100);
        await question.Reached.WaitAsync(CatchUp, Ct);
        await kafka.SendAsync(partition: 0, count: 5);
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 5, CatchUp);

        // 2. The client must not go away under the question: the consumer waits for the answer, and then leaves in order.
        var stop = service.StopAsync();
        await Task.Delay(200, Ct);
        Assert.False(stop.IsCompleted);
        question.Release();
        await stop.WaitAsync(CatchUp, Ct);

        var uncommitted = await kafka.UncommittedAsync(group);
        Assert.Equal((0, 100), (uncommitted[0], uncommitted[partition]));
    }

    [Theory]
    [InlineData("ledger", 500, 20, 50, 10_000, 40_000, true)]
    [InlineData("ledger", 1, 0, 1, 1, 8, true)]                     // a statement for every payment
    [InlineData("ledger", 1, 0, 1, 1, 7, false)]                    // less than a message for each of the 8 partitions
    [InlineData("", 500, 20, 50, 10_000, 40_000, false)]
    [InlineData("ledger", 0, 20, 50, 10_000, 40_000, false)]
    [InlineData("ledger", 500, -1, 50, 10_000, 40_000, false)]
    [InlineData("ledger", 500, 1001, 50, 10_000, 40_000, false)]
    [InlineData("ledger", 500, 20, 0, 10_000, 40_000, false)]       // Kafka would never hear of the offsets
    [InlineData("ledger", 500, 20, 1001, 10_000, 40_000, false)]
    [InlineData("ledger", 500, 20, 50, 499, 40_000, false)]         // a batch would never be full
    [InlineData("ledger", 500, 20, 50, 10_000, 9_999, false)]       // one partition could not get its limit
    public void Settings_Out_Of_Range_Stop_The_Service_At_Start(
        string group, int batchSize, int batchDelay, int commitInterval, int perPartition, int perInstance, bool valid)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Consumer:GroupId"] = group,
            ["Consumer:BatchSize"] = $"{batchSize}",
            ["Consumer:MaxBatchDelayMs"] = $"{batchDelay}",
            ["Consumer:CommitIntervalMs"] = $"{commitInterval}",
            ["Consumer:MaxUnwrittenPerPartition"] = $"{perPartition}",
            ["Consumer:MaxUnwritten"] = $"{perInstance}",
        }).Build();
        using var provider = new ServiceCollection().AddPaymentsConsumer(configuration.GetSection("Consumer")).BuildServiceProvider();

        var error = Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);    // what the host calls first

        Assert.Equal(valid, error is null);
        if (!valid)
            Assert.IsType<OptionsValidationException>(error);
    }

    [Theory]
    [InlineData(1, 10_000)]
    [InlineData(4, 10_000)]     // two instances: each partition has its full limit
    [InlineData(8, 5_000)]      // one instance: they share what the instance may keep
    public void Partitions_Share_The_Limit_Of_The_Instance_Equally(int partitions, int limit) =>
        Assert.Equal(limit, new ConsumerOptions().UnwrittenLimit(partitions));

    private RunningConsumer Start(string group, Dictionary<string, string?>? settings = null, bool failsCommits = false)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(settings ?? [])
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Kafka"] = kafka.BootstrapServers,
                ["Consumer:GroupId"] = group,
            })
            .Build();

        // As Program.cs has it, but the ledger and the Kafka client are the ones a test can watch.
        var services = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton<IConfiguration>(configuration)
            .AddSingleton(TimeProvider.System)
            .AddSingleton(db.DataSource)
            .AddPaymentsConsumer(configuration.GetSection("Consumer"))
            .AddSingleton(provider => new ScriptedLedger(ActivatorUtilities.CreateInstance<LedgerWriter>(provider)))
            .AddSingleton<ILedgerWriter>(provider => provider.GetRequiredService<ScriptedLedger>())
            .BuildServiceProvider();

        return new RunningConsumer(services, kafka, group, failsCommits);
    }

    private sealed class RunningConsumer : IAsyncDisposable
    {
        private readonly ServiceProvider services;
        private readonly KafkaFixture kafka;
        private readonly string group;
        private readonly ObservedConsumer consumer;
        private readonly Dictionary<string, MetricCollector<long>> metrics;

        public RunningConsumer(ServiceProvider services, KafkaFixture kafka, string group, bool failsCommits)
        {
            this.services = services;
            this.kafka = kafka;
            this.group = group;
            string[] instruments = ["ledger.consumer.lag", "ledger.consumer.unwritten", "ledger.payments.applied", "ledger.payments.duplicates"];
            metrics = instruments.ToDictionary(
                name => name, name => new MetricCollector<long>(services.GetRequiredService<IMeterFactory>(), LedgerMetrics.MeterName, name));

            consumer = ActivatorUtilities.CreateInstance<ObservedConsumer>(services);
            consumer.FailsCommits = failsCommits;
            _ = consumer.StartAsync(CancellationToken.None);
        }

        public ScriptedLedger Ledger => services.GetRequiredService<ScriptedLedger>();

        public ObservedKafka Kafka => consumer.Client ?? throw new InvalidOperationException("The consumer has not started.");

        /// <summary>How the ends of the paused partitions are asked for.</summary>
        public AskedEnds Ends => consumer.Ends;

        public long Total(string counter) => metrics[counter].GetMeasurementSnapshot().Sum(measurement => measurement.Value);

        public long? Gauge(string gauge, int partition)
        {
            metrics[gauge].RecordObservableInstruments();
            return metrics[gauge].GetMeasurementSnapshot().LastOrDefault(m => (int)m.Tags["partition"]! == partition)?.Value;
        }

        public Task WaitForGaugeAsync(string gauge, int partition, long value) =>
            Eventually.WaitUntilAsync(() => Gauge(gauge, partition) == value, CatchUp);

        public Task WaitUntilCommittedAsync() =>
            Eventually.WaitUntilAsync(async () => (await kafka.UncommittedAsync(group)).All(left => left == 0), CatchUp);

        /// <summary>Stops the consumer as the host does; what the loop has failed with, if it has, comes out here.</summary>
        public async Task StopAsync()
        {
            await consumer.StopAsync(CancellationToken.None);
            await consumer.ExecuteTask!;
        }

        public async ValueTask DisposeAsync()
        {
            await consumer.StopAsync(CancellationToken.None);
            consumer.Dispose();
            await services.DisposeAsync();
        }
    }

    private sealed class ObservedConsumer(
        IConfiguration configuration, IOptions<ConsumerOptions> options, ILedgerWriter ledger, LedgerMetrics metrics,
        TimeProvider time, ILogger<PaymentsConsumer> logger) : PaymentsConsumer(configuration, options, ledger, metrics, time, logger)
    {
        private volatile ObservedKafka? client;

        public bool FailsCommits { get; set; }

        public AskedEnds Ends { get; } = new();

        public ObservedKafka? Client => client;

        protected override IConsumer<string, string> Build(ConsumerBuilder<string, string> builder)
        {
            var consumer = ObservedKafka.Around(base.Build(builder), out var observed);
            observed.FailsCommits = FailsCommits;
            client = observed;
            return consumer;
        }

        protected override async Task<Dictionary<int, long>> AskEndsAsync(IReadOnlyCollection<TopicPartition> partitions)
        {
            await Ends.AskAsync();
            return await base.AskEndsAsync(partitions);
        }
    }

    /// <summary>The questions to Kafka for the ends of the paused partitions, with the test in between.</summary>
    private sealed class AskedEnds
    {
        private int asked;
        private volatile HeldBatch? held;
        private volatile Exception? error;

        public int Asked => Volatile.Read(ref asked);

        /// <summary>What comes back instead of an answer.</summary>
        public Exception? Error { get => error; set => error = value; }

        /// <summary>The next questions wait until the gate is released.</summary>
        public HeldBatch Hold() => held = new HeldBatch();

        public async Task AskAsync()
        {
            Interlocked.Increment(ref asked);
            if (held is { } gate)
                await gate.WaitAsync(CancellationToken.None);
            if (error is { } failure)
                throw failure;
        }
    }
}
