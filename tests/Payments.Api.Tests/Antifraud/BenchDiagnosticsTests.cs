using System.Text.Json;
using Payments.Api.Antifraud;

namespace Payments.Api.Tests.Antifraud;

public sealed class BenchDiagnosticsTests
{
    private sealed class Clock : TimeProvider
    {
        public long Second { get; set; } = 100;
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.FromUnixTimeSeconds(Second);
    }

    [Fact]
    public void Samples_Keep_Events_In_Their_Original_Second()
    {
        using var connections = new Connections();
        var clock = new Clock();
        var lines = new List<string>();
        var samples = new BenchSamples(clock, lines.Add);
        connections.Track("ConnectionEstablished", [(byte)2, (byte)0, 42L, "http", "localhost", 5401]);
        samples.Record("attempt", connections);
        samples.Record("attempt", connections);
        Assert.Empty(lines);

        clock.Second++;
        samples.Record("retry", connections);
        connections.Track("ConnectionClosed", [(byte)2, (byte)0, 42L]);
        clock.Second++;
        samples.Record("tick", connections);

        Assert.Equal(2, lines.Count);
        AssertSample(lines[0], 100, "attempt", 2, 1);
        AssertSample(lines[1], 101, "retry", 1, 0);
    }

    private static void AssertSample(string line, long second, string name, long value, long active)
    {
        const string prefix = "AF_SAMPLE ";
        Assert.StartsWith(prefix, line);
        using var json = JsonDocument.Parse(line[prefix.Length..]);
        Assert.Equal(second, json.RootElement.GetProperty("second").GetInt64());
        var counts = json.RootElement.GetProperty("counts");
        Assert.Equal(2, counts.EnumerateObject().Count());
        Assert.Equal(value, counts.GetProperty(name).GetInt64());
        Assert.Equal(active, counts.GetProperty("http2").GetInt64());
    }

    [Fact]
    public void Only_Distinct_Antifraud_Http2_Connections_Are_Counted()
    {
        using var connections = new Connections();
        const string opened = "ConnectionEstablished";
        connections.Track("RequestStart", null);
        connections.Track(opened, []);
        connections.Track(opened, ["2", 0, 1L]);
        connections.Track(opened, [(byte)2, 0, "1"]);
        connections.Track(opened, [(byte)2, 0, 1L]);
        connections.Track(opened, [(byte)1, 1, 1L, "http", "localhost", 5401]);
        connections.Track(opened, [(byte)2, 0, 2L, "http", "localhost", 5400]);
        Assert.Equal(0, connections.Active);

        foreach (var id in new[] { 3L, 3L, 4L })
            connections.Track(opened, [(byte)2, 0, id, "http", "localhost", 5401]);
        Assert.Equal(2, connections.Active);
        connections.Track("ConnectionClosed", [(byte)2, 0, 3L]);
        connections.Track("ConnectionClosed", [(byte)2, 0, 3L]);
        Assert.Equal(1, connections.Active);
    }
}
