using System.Diagnostics;
using System.Net.Http.Json;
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

        // The span of the request and not its trace alone: the batch of the ledger hangs right under it.
        foreach (var (trace, payment) in captured)
        {
            var message = Assert.Single(await MessagesOfAsync(payment.Id));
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
            do
            {
                trace = RecordedSpans.NewTrace();
                payment = await PayAsync(trace);
            }
            while (payment.Status != "captured");

            await Eventually.WaitUntilAsync(async () => (await MessagesOfAsync(payment.Id)).Count >= 2, CatchUp);
        }
        finally
        {
            await ExecuteAsync("DROP TRIGGER keep_outbox ON outbox; DROP FUNCTION keep_outbox()");
        }

        var message = Assert.Single((await MessagesOfAsync(payment.Id)).Distinct());
        Assert.Equal(trace.TraceId, message.TraceId);

        // Each time it was published is there to be seen in the trace.
        await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "outbox publish").Count >= 2, CatchUp);
    }

    /// <summary>What each message of payments.captured with the payment says of its trace.</summary>
    private async Task<IReadOnlyList<ActivityContext>> MessagesOfAsync(Guid payment) =>
        [.. (await platform.CapturedMessagesAsync())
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
