using System.Diagnostics.Metrics;

namespace Payments.Api.Telemetry;

/// <summary>The group insert of payments: how large its batches are, what it adds to the latency, what it refuses.</summary>
public sealed class InsertBatchingMetrics
{
    private readonly Histogram<int> _batchSize;
    private readonly Histogram<double> _wait;
    private readonly Counter<long> _overflow;
    private readonly Counter<long> _outcomeUnknown;

    public InsertBatchingMetrics(IMeterFactory meterFactory)
    {
        var meter = meterFactory.Create(PaymentsMetrics.MeterName);

        // Buckets of their own: those of the SDK start with 0, 5 and 10, and most batches and waits are below that.
        _batchSize = meter.CreateHistogram("payments.insert.batch.size", unit: "{payment}",
            description: "Payments written by one statement of the group insert",
            advice: new InstrumentAdvice<int> { HistogramBucketBoundaries = [1, 2, 3, 5, 8, 13, 21, 34, 55, 100] });

        _wait = meter.CreateHistogram("payments.insert.wait", unit: "ms",
            description: "From a payment queued for the group insert to its statement: the window, or the batch before it",
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = [0.5, 1, 2, 3, 5, 10, 20, 50, 100, 500] });

        _overflow = meter.CreateCounter<long>("payments.insert.overflow",
            description: "Payments refused with 503 because the queue of the group insert was full or the service was stopping");

        _outcomeUnknown = meter.CreateCounter<long>("payments.insert.outcome_unknown",
            description: "Inserts sent again because the first attempt ended without an answer");
    }

    /// <summary>As <see cref="PaymentsMetrics.StartCountersAtZero"/>, and called with it.</summary>
    public void StartCountersAtZero()
    {
        _overflow.Add(0);
        _outcomeUnknown.Add(0);
    }

    public void Batch(int size) => _batchSize.Record(size);

    public void Waited(TimeSpan wait) => _wait.Record(wait.TotalMilliseconds);

    public void Overflow() => _overflow.Add(1);

    public void OutcomeUnknown() => _outcomeUnknown.Add(1);
}
