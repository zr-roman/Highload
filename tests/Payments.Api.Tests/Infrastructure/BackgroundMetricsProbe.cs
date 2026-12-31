using System.Diagnostics.Metrics;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Payments.Api.Telemetry;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>Read the instruments exported by one Payments.Api instance, including both worker tags.</summary>
internal sealed class BackgroundMetricsProbe(IMeterFactory factory) : IDisposable
{
    private readonly MetricCollector<int> leader = new(factory, PaymentsMetrics.MeterName, "payments.background.leader");
    private readonly MetricCollector<long> losses = new(factory, PaymentsMetrics.MeterName, "payments.background.leadership_losses");
    private readonly MetricCollector<long> success = new(factory, PaymentsMetrics.MeterName, "payments.background.last_success_timestamp");

    public (int Leader, long Losses, long LastSuccess) Read(string worker)
    {
        leader.RecordObservableInstruments();
        losses.RecordObservableInstruments();
        success.RecordObservableInstruments();
        return (leader.GetMeasurementSnapshot().Last(m => (string)m.Tags["worker"]! == worker).Value,
            losses.GetMeasurementSnapshot().Last(m => (string)m.Tags["worker"]! == worker).Value,
            success.GetMeasurementSnapshot().Last(m => (string)m.Tags["worker"]! == worker).Value);
    }

    public void Dispose()
    {
        leader.Dispose();
        losses.Dispose();
        success.Dispose();
    }
}
