using System.Diagnostics.Metrics;

namespace Payments.Api.Telemetry;

internal sealed class BackgroundWorkerMetrics(string worker, TimeProvider clock, int queues = 1)
{
    private readonly long[] successes = new long[queues];
    private readonly KeyValuePair<string, object?> tag = new("worker", worker);
    private int leader;
    private long losses;

    internal void Acquired()
    {
        Array.Clear(successes);
        Volatile.Write(ref leader, 1);
    }

    internal void Released(bool lost)
    {
        Volatile.Write(ref leader, 0);
        if (lost)
            Interlocked.Increment(ref losses);
    }

    internal void Completed(int queue = 0) =>
        Volatile.Write(ref successes[queue], clock.GetUtcNow().ToUnixTimeSeconds());

    internal Measurement<int> Leader => new(Volatile.Read(ref leader), tag);
    internal Measurement<long> Losses => new(Volatile.Read(ref losses), tag);

    // A fast recovery queue must not hide another queue stuck in a pass.
    internal Measurement<long> LastSuccess
    {
        get
        {
            var oldest = long.MaxValue;
            for (var i = 0; i < successes.Length; i++)
                oldest = Math.Min(oldest, Volatile.Read(ref successes[i]));
            return new(Volatile.Read(ref leader) == 1 ? oldest : 0, tag);
        }
    }
}
