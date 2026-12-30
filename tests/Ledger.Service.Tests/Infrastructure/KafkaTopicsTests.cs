using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Payments.Api.Tests.Infrastructure;
using Platform;

namespace Ledger.Service.Tests.Infrastructure;

/// <summary>The check of the number of partitions at the start of the service, on a real Kafka.</summary>
[Collection("Consumer")]
public sealed class KafkaTopicsTests(KafkaFixture kafka)
{
    [Fact]
    public async Task Topic_With_Another_Number_Of_Partitions_Is_A_Warning_And_Not_A_Failed_Start()
    {
        var topic = $"partitions_{Guid.NewGuid():N}";
        var logs = new FakeLogger();
        await KafkaTopics.EnsureCreatedAsync(kafka.BootstrapServers, topic, 16, logs);

        // Creating it again with 8 succeeds and changes nothing: this is how the difference went unnoticed.
        await KafkaTopics.EnsureCreatedAsync(kafka.BootstrapServers, topic, 8, logs);

        // Repeated: a topic just created may be unknown to the broker for a moment, and that is not a warning.
        await Eventually.WaitUntilAsync(async () =>
        {
            await KafkaTopics.WarnIfPartitionsDifferAsync(kafka.BootstrapServers, topic, 8, logs);
            return Warnings(logs).Count > 0;
        }, TimeSpan.FromSeconds(30));

        var warning = Assert.Single(Warnings(logs));
        Assert.Contains("has 16 partitions, the code expects 8", warning, StringComparison.Ordinal);

        await KafkaTopics.WarnIfPartitionsDifferAsync(kafka.BootstrapServers, topic, 16, logs);
        Assert.Single(Warnings(logs));
    }

    private static List<string> Warnings(FakeLogger logs) =>
        [.. logs.Collector.GetSnapshot().Where(log => log.Level == LogLevel.Warning).Select(log => log.Message)];
}
