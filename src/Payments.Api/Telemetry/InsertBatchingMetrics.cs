using System.Diagnostics.Metrics;

namespace Payments.Api.Telemetry;

/// <summary>The group insert of payments: how large its batches are, what it adds to the latency, what it refuses.</summary>
public sealed class InsertBatchingMetrics
{
    private readonly Meter _meter;
    private readonly Histogram<int> _batchSize;
    private readonly Histogram<double> _wait;
    private readonly Counter<long> _overflow;
    private readonly Counter<long> _outcomeUnknown;
    private readonly Counter<long> _split;

    public InsertBatchingMetrics(IMeterFactory meterFactory)
    {
        _meter = meterFactory.Create(PaymentsMetrics.MeterName);

        // Buckets of their own: those of the SDK start with 0, 5 and 10, and most batches and waits are below that.
        _batchSize = _meter.CreateHistogram("payments.insert.batch.size", unit: "{payment}",
            description: "Payments of one statement of the group insert, recorded when the database has executed it",
            advice: new InstrumentAdvice<int> { HistogramBucketBoundaries = [1, 2, 3, 5, 8, 13, 21, 34, 55, 100] });

        _wait = _meter.CreateHistogram("payments.insert.wait", unit: "ms",
            description: "From a payment queued for the group insert to its statement, to its own one if the batch was split",
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = [0.5, 1, 2, 3, 5, 10, 20, 50, 100, 500] });

        _overflow = _meter.CreateCounter<long>("payments.insert.overflow",
            description: "Payments refused with 503 because the queue of the group insert was full or its writer had stopped");

        _outcomeUnknown = _meter.CreateCounter<long>("payments.insert.outcome_unknown",
            description: "Inserts sent again because the first attempt ended without an answer");

        _split = _meter.CreateCounter<long>("payments.insert.split",
            description: "Batches the database refused because of one row, their payments inserted one by one");
    }

    /// <summary>As <see cref="PaymentsMetrics.StartCountersAtZero"/>, and called with it.</summary>
    public void StartCountersAtZero()
    {
        _overflow.Add(0);
        _outcomeUnknown.Add(0);
        _split.Add(0);
    }

    /// <summary>The queue as it is at every export: with it at its capacity, payments are refused.</summary>
    public void ObserveQueue(Func<int> depth) =>
        _meter.CreateObservableGauge("payments.insert.queue.depth", depth, unit: "{payment}",
            description: "Payments in the queue of the group insert, with those cancelled there: they hold their places until the next batch");

    public void Batch(int size) => _batchSize.Record(size);

    public void Waited(TimeSpan wait) => _wait.Record(wait.TotalMilliseconds);

    public void Overflow() => _overflow.Add(1);

    public void OutcomeUnknown() => _outcomeUnknown.Add(1);

    public void Split() => _split.Add(1);
}
