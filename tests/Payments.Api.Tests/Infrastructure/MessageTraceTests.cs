using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Payments.Api.Telemetry;
using Platform;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>What a message says of its trace, and what is made of it.</summary>
public sealed class MessageTraceTests
{
    private const string Valid = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    [Fact]
    public void Trace_Written_To_A_Message_Is_The_Trace_Read_From_It()
    {
        var trace = MessageTrace.Read(MessageTrace.ToHeaders(Valid));

        Assert.Equal("0af7651916cd43dd8448eb211c80319c", trace.TraceId.ToHexString());
        Assert.Equal("b7ad6b7169203331", trace.SpanId.ToHexString());
        Assert.Equal(ActivityTraceFlags.Recorded, trace.TraceFlags);
        Assert.True(trace.IsRemote);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not a trace")]
    [InlineData("00-00000000000000000000000000000000-b7ad6b7169203331-01")]
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331")]
    [InlineData(null)]          // Kafka allows a header without a value
    public void Broken_Header_Is_No_Trace_And_No_Error(string? value) =>
        Assert.Equal(default, MessageTrace.Read(new Headers { { MessageTrace.Header, value is null ? null : Encoding.UTF8.GetBytes(value) } }));

    [Fact]
    public void Message_Without_A_Trace_Has_No_Header()
    {
        Assert.Null(MessageTrace.ToHeaders(null));
        Assert.Equal(default, MessageTrace.Read(null));
        Assert.Equal(default, MessageTrace.Read([]));
    }

    [Fact]
    public void Batch_Is_In_The_First_Sampled_Trace_And_Linked_To_All_Of_Them()
    {
        using var spans = new RecordedSpans(PaymentsTelemetry.ActivitySource);
        ActivityContext[] sampled = [RecordedSpans.NewTrace(), RecordedSpans.NewTrace()];

        using var batch = MessageTrace.StartBatch(PaymentsTelemetry.ActivitySource, "batch", ActivityKind.Internal,
            [default, RecordedSpans.NewTrace(sampled: false), .. sampled]);

        Assert.NotNull(batch);
        Assert.Equal(sampled[0].TraceId, batch.TraceId);
        Assert.Equal(sampled[0].SpanId, batch.ParentSpanId);
        Assert.Equal(sampled, batch.Links.Select(link => link.Context));
    }

    [Fact]
    public void Batch_With_Nothing_Sampled_Has_No_Span()
    {
        using var spans = new RecordedSpans(PaymentsTelemetry.ActivitySource);

        Assert.Null(MessageTrace.StartBatch(PaymentsTelemetry.ActivitySource, "batch", ActivityKind.Internal,
            [default, RecordedSpans.NewTrace(sampled: false)]));
    }
}
