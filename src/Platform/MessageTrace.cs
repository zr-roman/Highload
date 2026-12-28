using System.Diagnostics;
using System.Text;
using Confluent.Kafka;

namespace Platform;

/// <summary>
/// The trace of a payment on its way through the outbox and Kafka: the traceparent of W3C Trace Context, a column of the
/// outbox and a header of the message, and the spans of the batches that move many payments at once.
/// </summary>
/// <remarks>
/// Sampled traces only. The span of an unsampled one is not kept anywhere, so a reference to it would lead nowhere, and at
/// 1 % of the traces it would cost 99 payments of 100 some 60 bytes in the WAL and as many in Kafka. No tracestate: nothing
/// here sets one.
/// </remarks>
public static class MessageTrace
{
    /// <summary>The name of the header in Kafka, as the standard has it.</summary>
    public const string Header = "traceparent";

    /// <summary>The traceparent of the current span; null outside a sampled trace.</summary>
    public static string? Current =>
        Activity.Current is { Recorded: true, IdFormat: ActivityIdFormat.W3C } activity ? activity.Id : null;

    /// <summary>The headers of a message; null if it has no trace to carry.</summary>
    public static Headers? ToHeaders(string? traceParent) =>
        traceParent is null ? null : new Headers { { Header, Encoding.ASCII.GetBytes(traceParent) } };

    /// <summary>
    /// The span the message comes from. Default if there is none or the header is broken: the trace is a help to whoever
    /// looks into a payment, and no payment is refused because of it.
    /// </summary>
    public static ActivityContext Read(Headers? headers) =>
        headers is not null && headers.TryGetLastBytes(Header, out var value) && value is not null
            ? Parse(Encoding.ASCII.GetString(value))
            : default;

    /// <summary>As <see cref="Read"/>, for a traceparent of the outbox.</summary>
    public static ActivityContext Parse(string? traceParent) =>
        ActivityContext.TryParse(traceParent, traceState: null, isRemote: true, out var context) ? context : default;

    /// <summary>
    /// The span of a batch: a child of the first sampled of <paramref name="traces"/>, with a link to every sampled one, the
    /// first included. Null if none is sampled.
    /// </summary>
    /// <remarks>
    /// A child and not only links: the sampler decides by the parent. A span without one is sampled by its own random id, and
    /// at 1 % the batch of a sampled payment would be missing 99 times of 100. The others see the batch by its link.
    /// </remarks>
    /// <param name="startTime">When the batch began, if not now.</param>
    public static Activity? StartBatch(
        ActivitySource source, string name, ActivityKind kind, IEnumerable<ActivityContext> traces, DateTimeOffset startTime = default)
    {
        List<ActivityLink>? links = null;
        foreach (var trace in traces)
            if (trace.TraceFlags.HasFlag(ActivityTraceFlags.Recorded))
                (links ??= []).Add(new ActivityLink(trace));

        return links is null ? null : source.StartActivity(name, kind, links[0].Context, links: links, startTime: startTime);
    }
}
