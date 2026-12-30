namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// Kafka of the .NET tests, one version for all of them. It is the version of docker-compose.yml, of CI and of the cluster:
/// KafkaVersionTests in EndToEnd.Tests fails when one of them is updated alone.
/// </summary>
public static class ContainerImages
{
    // Not 4.0.0: see docker-compose.yml (KAFKA-19888).
    public const string KafkaVersion = "4.3.2";

    public const string Kafka = "apache/kafka:" + KafkaVersion;
}
