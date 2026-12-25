using System.Diagnostics;
using Npgsql;
using OpenTelemetry;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

/// <summary>What the writers of batches have in common: <see cref="PaymentInsertBatcher"/> and <see cref="TransitionBatcher{T}"/>.</summary>
internal static class WriteBatch
{
    /// <summary>
    /// Data exceptions and broken constraints: one row the database refuses fails the statement, and with it the payments
    /// of others. Not a timeout or a lack of resources: those would come again for every row.
    /// </summary>
    public static bool IsOfOneRow(PostgresException e) =>
        e.SqlState.StartsWith("22", StringComparison.Ordinal) || e.SqlState.StartsWith("23", StringComparison.Ordinal);

    /// <summary>
    /// The writer belongs to no request. The statement becomes a child of the first sampled one, with links to the others;
    /// with none of them sampled it is not traced, or every batch would be a trace of its own.
    /// </summary>
    /// <returns>What to dispose after the statement.</returns>
    public static IDisposable? Trace(string name, IReadOnlyCollection<ActivityContext> requests)
    {
        var sampled = requests.Where(request => request.TraceFlags.HasFlag(ActivityTraceFlags.Recorded)).ToList();
        if (sampled.Count == 0)
            return SuppressInstrumentationScope.Begin();

        var activity = PaymentsTelemetry.ActivitySource.StartActivity(
            name, ActivityKind.Internal, sampled[0], links: sampled.Skip(1).Select(request => new ActivityLink(request)));
        activity?.SetTag("batch.size", requests.Count);
        return activity;
    }
}
