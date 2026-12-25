using System.Diagnostics.Metrics;
using Payments.Api.Payments;

namespace Payments.Api.Telemetry;

/// <summary>The group write of the transitions, by the status they lead to: how large its batches are and what they leave undone.</summary>
public sealed class TransitionBatchingMetrics
{
    private readonly Histogram<int> _batchSize;
    private readonly Histogram<double> _wait;
    private readonly Counter<long> _outcomeUnknown;
    private readonly Counter<long> _alone;

    public TransitionBatchingMetrics(IMeterFactory meterFactory)
    {
        var meter = meterFactory.Create(PaymentsMetrics.MeterName);

        // The buckets of InsertBatchingMetrics, for the same reason.
        _batchSize = meter.CreateHistogram("payments.transition.batch.size", unit: "{payment}",
            description: "Payments in one statement of the group write of transitions, recorded when the database has executed it; tag status",
            advice: new InstrumentAdvice<int> { HistogramBucketBoundaries = [1, 2, 3, 5, 8, 13, 21, 34, 55, 100] });

        _wait = meter.CreateHistogram("payments.transition.wait", unit: "ms",
            description: "From a transition queued to the statement of its batch; tag status",
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = [0.5, 1, 2, 3, 5, 10, 20, 50, 100, 500] });

        _outcomeUnknown = meter.CreateCounter<long>("payments.transition.outcome_unknown",
            description: "Batches of transitions sent again because the first attempt ended without an answer; tag status");

        _alone = meter.CreateCounter<long>("payments.transition.alone",
            description: "Transitions a batch did not write and the saga wrote on its own: the row was held, or the database refused the batch; tag status");
    }

    /// <summary>As <see cref="PaymentsMetrics.StartCountersAtZero"/>, and called with it.</summary>
    public void StartCountersAtZero()
    {
        foreach (var status in new[] { PaymentStatus.Authorized.ToDb(), PaymentStatus.Captured.ToDb() })
        {
            _outcomeUnknown.Add(0, Tag(status));
            _alone.Add(0, Tag(status));
        }
    }

    public void Batch(string status, int size) => _batchSize.Record(size, Tag(status));

    public void Waited(string status, TimeSpan wait) => _wait.Record(wait.TotalMilliseconds, Tag(status));

    public void OutcomeUnknown(string status) => _outcomeUnknown.Add(1, Tag(status));

    public void Alone(string status) => _alone.Add(1, Tag(status));

    private static KeyValuePair<string, object?> Tag(string status) => new("status", status);
}
