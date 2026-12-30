using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using Confluent.Kafka;
using Contracts;
using Ledger.Service.Consuming;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Ledger.Service.Tests.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Payments.Api.Tests.Infrastructure;
using static Ledger.Service.Tests.Infrastructure.LedgerData;

namespace Ledger.Service.Tests.Consuming;

/// <summary>
/// The writer of one partition, without Kafka and without a database: what goes into a batch and when, in what order
/// the batches are written, and when the offset moves. The clock is the test's.
/// </summary>
public sealed class PartitionWriterTests : IAsyncLifetime
{
    private const int Partition = 3;

    private static readonly TimeSpan BatchDelay = TimeSpan.FromMilliseconds(20);
    private static readonly TimeSpan RevokeWait = TimeSpan.FromSeconds(2);

    private readonly FakeTimeProvider clock = new(DateTimeOffset.UtcNow);
    private readonly ServiceProvider services = new ServiceCollection().AddMetrics().BuildServiceProvider();
    private readonly ScriptedLedger ledger = new();
    private readonly List<PartitionWriter> writers = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        writers.ForEach(writer => writer.Stop());
        clock.Advance(RevokeWait);
        await Task.WhenAll(writers.Select(writer => writer.Completion));
        writers.ForEach(writer => writer.Dispose());
        await services.DisposeAsync();
    }

    [Fact]
    public async Task First_Payment_Of_A_Batch_Waits_For_Others_And_No_Longer_Than_It_May()
    {
        var writer = Writer();
        var payments = Add(writer, count: 3);

        // The clock stands still: however long the test waits, the time for others is not over.
        clock.Advance(BatchDelay - TimeSpan.FromMilliseconds(1));
        await Task.Delay(50, Ct);
        Assert.Empty(ledger.Attempts);
        Assert.Equal(3, writer.Unwritten);

        await WithTheClockAsync(() => writer.Unwritten == 0);
        Assert.Equal(payments, Assert.Single(ledger.Written).Payments);
    }

    [Fact]
    public async Task Full_Batch_And_What_Has_Gathered_Behind_It_Do_Not_Wait()
    {
        var writer = Writer(batchSize: 1);

        // As many as a batch takes: the clock stands still, and they are written all the same.
        var payments = Add(writer, count: 3);

        await Eventually.WaitUntilAsync(() => writer.Unwritten == 0);
        Assert.Equal(payments.Select(id => new[] { id }), ledger.Written.Select(batch => batch.Payments));
    }

    [Fact]
    public async Task Payments_That_Came_During_A_Slow_Write_Go_Together_Right_After_It()
    {
        var held = ledger.Hold(Partition);
        var writer = Writer();
        Add(writer, count: 1);
        await WithTheClockAsync(() => held.Reached.IsCompleted);

        var behind = Add(writer, count: 4, from: 1);
        clock.Advance(BatchDelay);
        held.Release();

        // They have waited long enough while the first batch was being written.
        await Eventually.WaitUntilAsync(() => writer.Unwritten == 0);
        Assert.Equal(2, ledger.Written.Count);
        Assert.Equal(behind, ledger.Written[1].Payments);
    }

    [Fact]
    public async Task Failed_Batch_Is_Tried_Again_Before_The_Next_One_So_The_Order_Is_Kept()
    {
        ledger.Hold(Partition).Release();   // the first batch gets through
        ledger.Fail(Partition);
        ledger.Fail(Partition);
        var writer = Writer(batchSize: 2);

        var payments = Add(writer, count: 7);

        await WithTheClockAsync(() => writer.Unwritten == 0);
        Assert.Equal(
            new[] { payments[..2], payments[2..4], payments[2..4], payments[2..4], payments[4..6], payments[6..] },
            ledger.Attempts.Select(batch => batch.Payments));
        Assert.Equal(payments, ledger.WrittenOf(Partition));
        Assert.Equal(107, writer.Position.Value);
    }

    [Fact]
    public async Task Batch_Has_One_Span_From_Its_First_Payment_To_Its_Last_Attempt_Linked_To_All_Its_Payments()
    {
        ledger.Fail(Partition);
        using var spans = new RecordedSpans(LedgerTelemetry.ActivitySource);
        var traces = Enumerable.Range(0, 3).Select(_ => RecordedSpans.NewTrace()).ToArray();
        var writer = Writer();
        var read = clock.GetUtcNow();

        writer.Add(100, Payment(merchantId: 42));       // of a trace that is not sampled
        for (var i = 0; i < traces.Length; i++)
            writer.Add(101 + i, Payment(merchantId: 42), traces[i]);

        await WithTheClockAsync(() => spans.LinkedTo(traces[0].TraceId, "ledger batch").Count > 0);
        Assert.Equal(2, ledger.Attempts.Count);
        var span = Assert.Single(spans.LinkedTo(traces[0].TraceId, "ledger batch"));
        Assert.Equal(traces, span.Links.Select(link => link.Context));
        Assert.Equal(traces[0].SpanId, span.ParentSpanId);      // or the sampler would drop it
        Assert.Equal(4, span.GetTagItem("messaging.batch.message_count"));
        Assert.Equal(read.UtcDateTime, span.StartTimeUtc);
    }

    [Fact]
    public async Task Offset_Moves_When_The_Batch_Is_In_The_Ledger_And_Not_Before()
    {
        var held = ledger.Hold(Partition);
        var writer = Writer();
        Assert.True(writer.Position.IsSpecial);

        Add(writer, count: 2);
        await WithTheClockAsync(() => held.Reached.IsCompleted);

        Assert.Equal((100, 2), (writer.Position.Value, writer.Unwritten));

        held.Release();
        await Eventually.WaitUntilAsync(() => writer.Unwritten == 0);

        Assert.Equal(102, writer.Position.Value);           // the next message to read, as Kafka counts a committed offset
    }

    [Fact]
    public async Task Rejected_Events_Are_Kept_And_The_Payments_Among_Them_Are_Written()
    {
        var writer = Writer();
        writer.Reject(100, Rejected(100));
        var payment = Payment(merchantId: 42);
        writer.Add(101, payment);
        writer.Reject(102, Rejected(102));

        await WithTheClockAsync(() => writer.Unwritten == 0);

        Assert.Equal([payment.PaymentId], ledger.WrittenOf(Partition));
        Assert.Equal([100, 102], ledger.Rejected.Select(rejected => rejected.Offset));
        Assert.Equal(103, writer.Position.Value);
    }

    [Fact]
    public async Task Offset_Does_Not_Pass_A_Rejected_Event_Before_It_Is_Kept()
    {
        ledger.FailsToReject = 1;
        var writer = Writer(batchSize: 1);
        writer.Reject(100, Rejected(100));

        await Eventually.WaitUntilAsync(() => ledger.FailsToReject == 0);
        await Task.Delay(50, Ct);                           // the clock stands still: no second attempt yet
        Assert.Equal((100, 1), (writer.Position.Value, writer.Unwritten));

        await WithTheClockAsync(() => writer.Unwritten == 0);
        Assert.Equal(100, Assert.Single(ledger.Rejected).Offset);
        Assert.Equal(101, writer.Position.Value);
    }

    [Fact]
    public async Task Writer_Of_A_Revoked_Partition_Finishes_Its_Statement_And_Writes_Nothing_More()
    {
        var held = ledger.Hold(Partition);
        var writer = Writer(batchSize: 1);
        var payments = Add(writer, count: 3);
        await held.Reached.WaitAsync(Eventually.DefaultTimeout, Ct);

        writer.Stop();
        await Task.Delay(50, Ct);
        Assert.False(writer.Completion.IsCompleted);        // the statement is not cut off

        held.Release();
        await writer.Completion.WaitAsync(Eventually.DefaultTimeout, Ct);
        Assert.Equal(payments[..1], ledger.WrittenOf(Partition));
        Assert.Single(ledger.Attempts);
        Assert.Equal(101, writer.Position.Value);           // what the consumer commits before the partition goes
    }

    [Fact]
    public async Task Partition_Revoked_Right_Before_The_Write_Is_Not_Written()
    {
        // The clock is looked at twice: when the payment is read, and when the writer has seen it and is about to gather
        // the batch. The second time is the moment.
        var looks = 0;
        var moment = new WatchedClock();
        var writer = Writer(batchSize: 1, time: moment);
        moment.OnLook = () =>
        {
            if (++looks == 2)
                writer.Stop();
        };

        Add(writer, count: 1);

        await writer.Completion.WaitAsync(Eventually.DefaultTimeout, Ct);
        Assert.Empty(ledger.Attempts);
    }

    [Fact]
    public async Task Writer_Of_A_Revoked_Partition_Keeps_Nothing_But_The_Batch_It_Is_Writing()
    {
        var held = ledger.Hold(Partition);
        var writer = Writer(batchSize: 2);
        var read = AddAndForget(writer, count: 100);
        await held.Reached.WaitAsync(Eventually.DefaultTimeout, Ct);

        writer.Stop();

        // The write does not end, and the payments behind it are garbage already.
        GC.Collect();
        Assert.InRange(read.Count(payment => payment.IsAlive), 0, 2);
        Assert.False(writer.Completion.IsCompleted);
        held.Release();
    }

    [Fact]
    public async Task Writer_Of_A_Revoked_Partition_Does_Not_Try_A_Failed_Batch_Again()
    {
        ledger.Fail(Partition);
        var writer = Writer(batchSize: 1);
        Add(writer, count: 1);
        await Eventually.WaitUntilAsync(() => ledger.Attempts.Count == 1);

        writer.Stop();

        await writer.Completion.WaitAsync(Eventually.DefaultTimeout, Ct);
        Assert.Single(ledger.Attempts);
        Assert.Equal(100, writer.Position.Value);
    }

    [Fact]
    public async Task Statement_That_Does_Not_Finish_In_Time_Is_Interrupted_And_Its_Offset_Stays()
    {
        var held = ledger.Hold(Partition);
        var writer = Writer(batchSize: 1);
        Add(writer, count: 1);
        await held.Reached.WaitAsync(Eventually.DefaultTimeout, Ct);

        writer.Stop();
        clock.Advance(RevokeWait - TimeSpan.FromMilliseconds(1));
        writer.Stop();                                      // the statement gets no more time for it
        await Task.Delay(50, Ct);
        Assert.False(writer.Completion.IsCompleted);

        clock.Advance(TimeSpan.FromMilliseconds(1));

        await writer.Completion.WaitAsync(Eventually.DefaultTimeout, Ct);
        Assert.Empty(ledger.Written);
        Assert.Equal(100, writer.Position.Value);
    }

    private PartitionWriter Writer(int batchSize = 500, TimeProvider? time = null)
    {
        var writer = new PartitionWriter(
            new TopicPartition(Topics.PaymentsCaptured, Partition),
            ownership: writers.Count + 1,
            new ConsumerOptions { BatchSize = batchSize, MaxBatchDelayMs = (int)BatchDelay.TotalMilliseconds, RevokeWaitMs = (int)RevokeWait.TotalMilliseconds },
            ledger,
            new LedgerMetrics(services.GetRequiredService<IMeterFactory>()),
            time ?? clock,
            NullLogger.Instance);
        writers.Add(writer);
        return writer;
    }

    private static RejectedEvent Rejected(long offset) =>
        new(Topics.PaymentsCaptured, Partition, offset, TimestampMs: 0, "the message has no value", Payload: null);

    /// <summary>Messages with the offsets from 100 on, or further from there; returns the ids of the payments.</summary>
    private static Guid[] Add(PartitionWriter writer, int count, int from = 0)
    {
        var payments = Enumerable.Range(0, count).Select(_ => Payment(merchantId: 42)).ToArray();
        for (var i = 0; i < count; i++)
            writer.Add(100 + from + i, payments[i]);

        return [.. payments.Select(payment => payment.PaymentId)];
    }

    /// <summary>Messages that only the writer holds from now on.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] AddAndForget(PartitionWriter writer, int count)
    {
        var payments = Enumerable.Range(0, count).Select(_ => Payment(merchantId: 42)).ToArray();
        for (var i = 0; i < count; i++)
            writer.Add(100 + i, payments[i]);

        return [.. payments.Select(payment => new WeakReference(payment))];
    }

    /// <summary>
    /// The clock goes on until it happens. One step may be too few: a writer that looked at the clock before the step and
    /// set its timer after it waits for the next one.
    /// </summary>
    private Task WithTheClockAsync(Func<bool> condition) => Eventually.WaitUntilAsync(() =>
    {
        clock.Advance(TimeSpan.FromMilliseconds(500));
        return condition();
    });

    private sealed class WatchedClock : TimeProvider
    {
        public Action? OnLook { get; set; }

        public override long GetTimestamp()
        {
            OnLook?.Invoke();
            return base.GetTimestamp();
        }
    }
}
