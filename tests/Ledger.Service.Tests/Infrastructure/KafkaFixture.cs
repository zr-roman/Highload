using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Contracts;
using Payments.Api.Tests.Infrastructure;
using Testcontainers.Kafka;
using static Ledger.Service.Tests.Infrastructure.LedgerData;

namespace Ledger.Service.Tests.Infrastructure;

/// <summary>Kafka with the topic the ledger reads, as the services create it. The image of the end-to-end tests.</summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    private static readonly List<TopicPartition> Partitions =
        [.. Enumerable.Range(0, Topics.PaymentsCapturedPartitions).Select(partition => new TopicPartition(Topics.PaymentsCaptured, partition))];

    private readonly KafkaContainer container = new KafkaBuilder("apache/kafka:4.0.0").Build();

    private IAdminClient admin = null!;
    private IProducer<string, string> producer = null!;

    public string BootstrapServers => container.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        await container.StartAsync();
        admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();
        producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = BootstrapServers, Acks = Acks.All }).Build();
        await admin.CreateTopicsAsync(
            [new TopicSpecification { Name = Topics.PaymentsCaptured, NumPartitions = Topics.PaymentsCapturedPartitions, ReplicationFactor = 1 }]);

        // The topic is created before each of its partitions has a leader.
        await Eventually.WaitUntilAsync(async () =>
        {
            try
            {
                return (await EndsAsync()).Length == Partitions.Count;
            }
            catch (KafkaException)
            {
                return false;
            }
        }, TimeSpan.FromSeconds(30));
    }

    public async ValueTask DisposeAsync()
    {
        producer.Dispose();
        admin.Dispose();
        await container.DisposeAsync();
    }

    /// <summary>A consumer group that has read the topic to its end: a test gets its own payments and none of the others'.</summary>
    public async Task<string> NewGroupAsync()
    {
        var group = $"ledger_{Guid.NewGuid():N}";
        var ends = (await EndsAsync()).Select((end, partition) => new TopicPartitionOffset(Partitions[partition], end)).ToList();

        // Kafka may not have a coordinator ready for a group it has never heard of.
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                await admin.AlterConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitionOffsets(group, ends)]);
                return group;
            }
            catch (KafkaException) when (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(30))
            {
                await Task.Delay(100);
            }
        }
    }

    /// <summary>New payments of merchant 42, one after another to one partition; returns their ids in that order.</summary>
    public async Task<Guid[]> SendAsync(int partition, int count, Headers? headers = null)
    {
        var payments = Enumerable.Range(0, count).Select(_ => Payment(merchantId: 42)).ToArray();
        await Task.WhenAll(payments.Select(payment => producer.ProduceAsync(Partitions[partition], new Message<string, string>
        {
            Key = payment.MerchantId.ToString(CultureInfo.InvariantCulture),
            Value = JsonSerializer.Serialize(payment, ContractsJson.Default.PaymentCaptured),
            Headers = headers,
        })));
        return [.. payments.Select(payment => payment.PaymentId)];
    }

    /// <summary>Messages as they are, one after another to one partition; null for one without a value.</summary>
    public async Task SendRawAsync(int partition, params string?[] values)
    {
        foreach (var value in values)
            await producer.ProduceAsync(Partitions[partition], new Message<string, string> { Key = "42", Value = value! });
    }

    /// <summary>How many messages of each partition the group has not committed.</summary>
    public async Task<long[]> UncommittedAsync(string group)
    {
        var committed = (await admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(group, Partitions)]))
            .Single().Partitions.ToDictionary(p => p.Partition.Value, p => p.Offset.Value);
        return [.. (await EndsAsync()).Select((end, partition) => end - committed[partition])];
    }

    private async Task<long[]> EndsAsync()
    {
        var ends = await admin.ListOffsetsAsync(
            Partitions.Select(partition => new TopicPartitionOffsetSpec { TopicPartition = partition, OffsetSpec = OffsetSpec.Latest() }));
        return [.. ends.ResultInfos.OrderBy(end => end.TopicPartitionOffsetError.Partition.Value).Select(end => end.TopicPartitionOffsetError.Offset.Value)];
    }

    /// <summary>
    /// Another member joins the group, takes its half of the partitions, reads nothing and leaves: every partition of
    /// the one consumer that was there is revoked twice, and in the end it has them all again.
    /// </summary>
    public async Task JoinAndLeaveAsync(string group, CancellationToken cancellationToken)
    {
        using var other = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = group,
            EnableAutoCommit = false,
        }).Build();
        other.Subscribe(Topics.PaymentsCaptured);

        await Task.Run(() =>
        {
            while (other.Assignment.Count == 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                other.Consume(TimeSpan.FromMilliseconds(100));
            }
        }, cancellationToken);
        other.Close();
    }
}

/// <summary>Kafka and PostgreSQL together, for the consumer.</summary>
[CollectionDefinition("Consumer")]
public sealed class ConsumerCollection : ICollectionFixture<KafkaFixture>, ICollectionFixture<PostgresFixture>;
