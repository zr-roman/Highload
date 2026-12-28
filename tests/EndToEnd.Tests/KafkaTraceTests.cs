using System.Diagnostics;
using System.Net.Http.Json;
using Confluent.Kafka;
using Contracts;
using EndToEnd.Tests.Infrastructure;
using Ledger.Service.Telemetry;
using Payments.Api.Payments;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;
using Platform;

namespace EndToEnd.Tests;

/// <summary>The trace of a payment from its request to the ledger: through the outbox, the relay and Kafka.</summary>
[Collection("Platform")]
public sealed class KafkaTraceTests(PlatformFixture platform)
{
    private static readonly TimeSpan CatchUp = TimeSpan.FromSeconds(30);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Trace_Goes_From_The_Request_To_The_Batch_Of_The_Ledger()
    {
        using var spans = new RecordedSpans(PaymentsTelemetry.ActivitySource, LedgerTelemetry.ActivitySource);

        // Together, so that some of them share their batches; the bank and the antifraud refuse a few of them.
        var paid = await Task.WhenAll(Enumerable.Range(0, 40).Select(async _ =>
        {
            var trace = RecordedSpans.NewTrace();
            return (Trace: trace, Payment: await PayAsync(trace));
        }));

        var captured = paid.Where(p => p.Payment.Status == "captured").ToList();
        Assert.NotEmpty(captured);
        foreach (var (trace, _) in captured)
            await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "ledger batch").Count > 0, CatchUp);

        // Every final status has an event, and the relay publishes it in the trace of the payment.
        foreach (var (trace, _) in paid.Where(p => p.Payment.Status is "captured" or "declined" or "voided"))
            await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "outbox publish").Count > 0, CatchUp);

        // The ledger has written them all, so one reading of the topic finds every message.
        var messages = await platform.CapturedMessagesAsync();

        // The span of the request and not its trace alone: the batch of the ledger hangs right under it.
        foreach (var (trace, payment) in captured)
        {
            var message = Assert.Single(TracesOf(payment.Id, messages));
            Assert.Equal(trace.TraceId, message.TraceId);
            Assert.NotEqual(trace.SpanId, message.SpanId);
            Assert.Contains(spans.LinkedTo(trace.TraceId, "ledger batch"), batch => batch.Links.Any(link => link.Context.SpanId == message.SpanId));
        }
    }

    [Fact]
    public async Task Event_Published_Again_Carries_The_Same_Trace()
    {
        using var spans = new RecordedSpans(PaymentsTelemetry.ActivitySource, LedgerTelemetry.ActivitySource);

        // The relay publishes a batch, cannot delete it and publishes it again, as after a crash between the two.
        await ExecuteAsync("""
            CREATE FUNCTION keep_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the outbox stays'; END $$;
            CREATE TRIGGER keep_outbox BEFORE DELETE ON outbox EXECUTE FUNCTION keep_outbox();
            """);
        ActivityContext trace;
        PaymentResponse payment;
        try
        {
            (trace, payment) = await PayUntilCapturedAsync();

            // Read again and again: the second copy is what the test waits for.
            await Eventually.WaitUntilAsync(
                async () => TracesOf(payment.Id, await platform.CapturedMessagesAsync()).Count >= 2, CatchUp);
        }
        finally
        {
            await ExecuteAsync("DROP TRIGGER keep_outbox ON outbox; DROP FUNCTION keep_outbox()");
        }

        var message = Assert.Single(TracesOf(payment.Id, await platform.CapturedMessagesAsync()).Distinct());
        Assert.Equal(trace.TraceId, message.TraceId);

        // Each time it was published is there to be seen in the trace.
        await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "outbox publish").Count >= 2, CatchUp);
    }

    /// <summary>
    /// The bank and the antifraud refuse about one payment in seven, so the first or the second try is captured as a rule.
    /// Twenty refusals in a row mean that the services are broken, and the test says what they answered.
    /// </summary>
    private async Task<(ActivityContext Trace, PaymentResponse Payment)> PayUntilCapturedAsync()
    {
        const int attempts = 20;
        var statuses = new List<string>(attempts);
        while (statuses.Count < attempts)
        {
            var trace = RecordedSpans.NewTrace();
            var payment = await PayAsync(trace);
            if (payment.Status == "captured")
                return (trace, payment);
            statuses.Add(payment.Status);
        }

        throw new InvalidOperationException($"No payment was captured in {attempts} attempts: {string.Join(", ", statuses)}");
    }

    /// <summary>What each of the messages with the payment says of its trace.</summary>
    private static IReadOnlyList<ActivityContext> TracesOf(Guid payment, IReadOnlyList<Message<string, string>> messages) =>
        [.. messages
            .Where(message => message.Value.Contains(payment.ToString(), StringComparison.Ordinal))
            .Select(message => MessageTrace.Read(message.Headers))];

    private async Task<PaymentResponse> PayAsync(ActivityContext trace)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/payments")
        {
            Content = JsonContent.Create(new CreatePaymentRequest(5_000_000 + Random.Shared.Next(1_000_000), 10000, "RUB")),
        };
        request.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        request.Headers.Add("traceparent", RecordedSpans.TraceParent(trace));
        using var response = await platform.Payments.SendAsync(request, Ct);
        Assert.True(response.IsSuccessStatusCode, $"POST /payments returned {(int)response.StatusCode}");
        return (await response.Content.ReadFromJsonAsync<PaymentResponse>(Ct))!;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var command = platform.PaymentsDb.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }
}
