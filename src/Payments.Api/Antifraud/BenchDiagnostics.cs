using System.Diagnostics.Tracing;
using System.Text.Json;

namespace Payments.Api.Antifraud;

// Matrix only. Bucket events at their source so delayed console reads do not move the measurement window.
internal static class BenchDiagnostics
{
    internal static readonly bool Enabled = Environment.GetEnvironmentVariable("MATRIX_AF_DIAGNOSTICS") == "1";
    private static readonly BenchSamples? Samples = Enabled ? new(TimeProvider.System, Console.WriteLine) : null;
    private static readonly Connections? Http2 = Enabled ? new Connections() : null;
    private static readonly Timer? Flush = Enabled ? new Timer(_ => Record("tick"), null, 500, 500) : null;

    internal static void Record(string name) => Samples?.Record(name, Http2!);
}

internal sealed class BenchSamples(TimeProvider clock, Action<string> write)
{
    private readonly Lock gate = new();
    private readonly Dictionary<string, long> counts = [];
    private long second = clock.GetUtcNow().ToUnixTimeSeconds();

    internal void Record(string name, Connections connections)
    {
        lock (gate)
        {
            var now = clock.GetUtcNow().ToUnixTimeSeconds();
            if (now != second)
            {
                counts["http2"] = connections.Active;
                write("AF_SAMPLE " + JsonSerializer.Serialize(new { second, counts }));
                counts.Clear();
                second = now;
            }
            counts[name] = counts.GetValueOrDefault(name) + 1;
        }
    }
}

// System.Net.Http ConnectionEstablished/Closed fields: major, minor, id, scheme, host, port.
internal sealed class Connections : EventListener
{
    private readonly System.Collections.Concurrent.ConcurrentDictionary<long, byte> ids = new();
    internal int Active => ids.Count;

    protected override void OnEventSourceCreated(EventSource source)
    {
        if (source.Name == "System.Net.Http") EnableEvents(source, EventLevel.Informational);
    }

    protected override void OnEventWritten(EventWrittenEventArgs data) => Track(data.EventName, data.Payload);

    internal void Track(string? eventName, IReadOnlyList<object?>? payload)
    {
        if (payload is not { Count: >= 3 } fields || fields[0] is not byte major || major != 2 ||
            fields[2] is not long id) return;
        if (eventName == "ConnectionEstablished" && fields.Count >= 6 && fields[5] is 5401)
            ids.TryAdd(id, 0);
        if (eventName == "ConnectionClosed") ids.TryRemove(id, out _);
    }
}

// Registered inside the standard HTTP resilience handler so each retry is visible.
internal sealed class BenchAttemptHandler : DelegatingHandler
{
    private static readonly HttpRequestOptionsKey<bool> Sent = new("Matrix.Antifraud.Sent");

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
    {
        BenchDiagnostics.Record("attempt");
        if (request.Options.TryGetValue(Sent, out _)) BenchDiagnostics.Record("retry");
        request.Options.Set(Sent, true);
        try
        {
            return await base.SendAsync(request, token);
        }
        catch (OperationCanceledException)
        {
            BenchDiagnostics.Record("httpCancelled");
            throw;
        }
    }
}
