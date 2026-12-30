using System.Text.RegularExpressions;
using Payments.Api.Tests.Infrastructure;

namespace EndToEnd.Tests;

/// <summary>
/// The tests run the same Kafka as the laptop, CI and the cluster. In November 2026 only docker-compose.yml was updated,
/// and the tests stayed on the old version for weeks. No containers here: the test only reads the files.
/// </summary>
public sealed class KafkaVersionTests
{
    private const string Image = @"^\s*image:\s*apache/kafka:(\S+)";

    [Theory]
    [InlineData("docker-compose.yml", Image)]
    [InlineData("frontend/e2e/compose.yaml", Image)]
    [InlineData(".github/workflows/backend-ci.yml", Image)]
    [InlineData("deploy/k8s/kafka.yaml", @"^\s+version:\s*(\S+)")] // Strimzi takes a version, not an image
    public void Kafka_Version_Is_The_Same_As_In_The_Tests(string file, string pattern)
    {
        var text = File.ReadAllText(Path.Combine(RepositoryRoot(), file));

        var version = Assert.Single(Regex.Matches(text, pattern, RegexOptions.Multiline)).Groups[1].Value;

        Assert.Equal(ContainerImages.KafkaVersion, version);
    }

    private static string RepositoryRoot()
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(root.FullName, "payments-platform.slnx")))
            root = root.Parent ?? throw new DirectoryNotFoundException("Cannot locate the payments repository");
        return root.FullName;
    }
}
