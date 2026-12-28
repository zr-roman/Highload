using System.Collections.Concurrent;
using System.Diagnostics;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// The spans of the given sources that have ended since it was made. Every trace is sampled meanwhile, for the whole
/// process: tests that run side by side look for the traces of their own.
/// </summary>
public sealed class RecordedSpans : IDisposable
{
    private readonly ConcurrentQueue<Activity> spans = new();
    private readonly ActivityListener listener;

    /// <param name="sources">
    /// The sources themselves and not their names: one created while a listener is being added breaks the adding.
    /// </param>
    public RecordedSpans(params ActivitySource[] sources)
    {
        var names = sources.Select(source => source.Name).ToHashSet();
        listener = new ActivityListener
        {
            ShouldListenTo = source => names.Contains(source.Name),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
    }

    /// <summary>A trace that somebody else has begun.</summary>
    public static ActivityContext NewTrace(bool sampled = true) => new(
        ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(),
        sampled ? ActivityTraceFlags.Recorded : ActivityTraceFlags.None, isRemote: true);

    /// <summary>As the header of a message or a column of the outbox has it.</summary>
    public static string TraceParent(ActivityContext trace) => $"00-{trace.TraceId}-{trace.SpanId}-{(byte)trace.TraceFlags:x2}";

    /// <summary>The spans of that name with a link to a span of the trace.</summary>
    public IReadOnlyList<Activity> LinkedTo(ActivityTraceId trace, string name) =>
        [.. spans.Where(span => span.OperationName == name && span.Links.Any(link => link.Context.TraceId == trace))];

    public void Dispose() => listener.Dispose();
}
