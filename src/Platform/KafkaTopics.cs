using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;

namespace Platform;

public static class KafkaTopics
{
    /// <summary>
    /// Creates the topic if it does not exist yet. Both services call this at startup,
    /// so it does not matter which one starts first.
    /// </summary>
    public static async Task EnsureCreatedAsync(string bootstrapServers, string topic, int partitions, ILogger logger) =>
        await EnsureCreatedAsync(bootstrapServers, [(topic, partitions)], logger);

    /// <summary>The same for several topics, in one request: for a consumer of more than one topic.</summary>
    public static async Task EnsureCreatedAsync(
        string bootstrapServers, IReadOnlyCollection<(string Topic, int Partitions)> topics, ILogger logger)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();
        await EnsureCreatedAsync(admin, topics, logger);
    }

    /// <summary>
    /// The same through an admin client that already exists, such as one that shares a producer's connections
    /// (DependentAdminClientBuilder).
    /// </summary>
    public static async Task EnsureCreatedAsync(IAdminClient admin, string topic, int partitions, ILogger logger) =>
        await EnsureCreatedAsync(admin, [(topic, partitions)], logger);

    /// <summary>
    /// Several topics in one request: one wait, not one per topic, when the controller does not answer.
    /// </summary>
    public static async Task EnsureCreatedAsync(
        IAdminClient admin, IReadOnlyCollection<(string Topic, int Partitions)> topics, ILogger logger)
    {
        try
        {
            // A timeout of its own: by default the request waits up to a minute for a broker that is not there,
            // and the caller (StartupRetry) would rather try again sooner.
            // ReplicationFactor -1: the broker's default.replication.factor, 3 in the cluster (deploy/k8s/kafka.yaml),
            // 1 with the single broker of docker-compose and the tests.
            await admin.CreateTopicsAsync(
                topics.Select(t => new TopicSpecification { Name = t.Topic, NumPartitions = t.Partitions, ReplicationFactor = -1 }),
                new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(5) });

            foreach (var (topic, partitions) in topics)
                KafkaTopicsLog.Created(logger, topic, partitions);
        }
        catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
        {
            // Some of them existed already: the exception carries the outcome of each.
            foreach (var result in e.Results)
            {
                if (result.Error.Code == ErrorCode.NoError)
                    KafkaTopicsLog.CreatedByPeer(logger, result.Topic);
                else
                    KafkaTopicsLog.AlreadyExists(logger, result.Topic);
            }
        }
    }

    /// <summary>
    /// Logs a warning if the topic has another number of partitions than the code expects: CreateTopics leaves a topic that
    /// exists as it is. Never fails the caller, and asks once: this is a hint, and a topic may also grow after the start.
    /// </summary>
    public static async Task WarnIfPartitionsDifferAsync(string bootstrapServers, string topic, int expected, ILogger logger)
    {
        try
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();
            var described = await admin.DescribeTopicsAsync(
                TopicCollection.OfTopicNames([topic]),
                new DescribeTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(5) });

            var actual = described.TopicDescriptions.Single().Partitions.Count;
            if (actual != expected)
                KafkaTopicsLog.PartitionsDiffer(logger, topic, actual, expected);
        }
        catch (DescribeTopicsException e) when (e.Results.TopicDescriptions.All(t => t.Error.Code == ErrorCode.UnknownTopicOrPart))
        {
            // Created a moment ago, with the expected number, and the broker that answered has not heard of it yet.
        }
        catch (KafkaException e)
        {
            KafkaTopicsLog.PartitionsUnknown(logger, topic, e.Error.Reason);
        }
    }
}

internal static partial class KafkaTopicsLog
{
    [LoggerMessage(EventId = 1052, Level = LogLevel.Information, Message = "Created Kafka topic {Topic} with {Partitions} partitions")]
    internal static partial void Created(ILogger logger, string topic, int partitions);

    [LoggerMessage(EventId = 1053, Level = LogLevel.Information, Message = "Created Kafka topic {Topic}")]
    internal static partial void CreatedByPeer(ILogger logger, string topic);

    [LoggerMessage(EventId = 1054, Level = LogLevel.Debug, Message = "Kafka topic {Topic} already exists")]
    internal static partial void AlreadyExists(ILogger logger, string topic);

    [LoggerMessage(EventId = 1068, Level = LogLevel.Warning, Message = "Kafka topic {Topic} has {Actual} partitions, the code expects {Expected}: bring Contracts/Topics.cs, deploy/k8s/kafka.yaml and the alerts in line")]
    internal static partial void PartitionsDiffer(ILogger logger, string topic, int actual, int expected);

    [LoggerMessage(EventId = 1069, Level = LogLevel.Warning, Message = "Could not check the number of partitions of Kafka topic {Topic}: {Error}")]
    internal static partial void PartitionsUnknown(ILogger logger, string topic, string error);
}
