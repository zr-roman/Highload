using System.Diagnostics;
using System.Net.Http.Json;
using System.Text.Json;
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
            return (Trace: trace, Payment: await PayAsync(trace, Ct));
        }));

        var captured = paid.Where(p => p.Payment.Status == "captured").ToList();
        Assert.NotEmpty(captured);
        foreach (var (trace, _) in captured)
            await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "ledger batch").Count > 0, CatchUp);

        // Every final status has an event, and the relay publishes it in the trace of the payment.
        foreach (var (trace, _) in paid.Where(p => p.Payment.Status is "captured" or "declined" or "voided"))
            await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "outbox publish").Count > 0, CatchUp);

        // The ledger has written them all, so one reading of the topic finds every message.
        var messages = await CapturedTracesAsync();

        // The span of the request and not its trace alone: the batch of the ledger hangs right under it.
        foreach (var (trace, payment) in captured)
        {
            var message = Assert.Single(messages[payment.Id]);
            Assert.Equal(trace.TraceId, message.TraceId);
            Assert.NotEqual(trace.SpanId, message.SpanId);
            Assert.Contains(spans.LinkedTo(trace.TraceId, "ledger batch"), batch => batch.Links.Any(link => link.Context.SpanId == message.SpanId));
        }
    }

    [Fact]
    public async Task Event_Published_Again_Carries_The_Same_Trace()
    {
        using var spans = new RecordedSpans(PaymentsTelemetry.ActivitySource, LedgerTelemetry.ActivitySource);

        // The relay publishes the event, its row survives the first DELETE, and the relay publishes it again, as after a
        // crash between the two. Only events of captured payments: the bank or the antifraud may refuse the first tries,
        // and a second PaymentFinalized would stay in the topic and break the count of MoneyAddsUpTests.
        await ExecuteAsync("""
            CREATE TABLE outbox_kept (id bigint PRIMARY KEY);
            CREATE FUNCTION keep_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF OLD.topic = 'payments.captured' THEN
                    INSERT INTO outbox_kept VALUES (OLD.id) ON CONFLICT DO NOTHING;
                    IF FOUND THEN RETURN NULL; END IF;
                END IF;
                RETURN OLD;
            END $$;
            CREATE TRIGGER keep_outbox BEFORE DELETE ON outbox FOR EACH ROW EXECUTE FUNCTION keep_outbox();
            """);
        ActivityContext trace;
        PaymentResponse payment;
        try
        {
            (trace, payment) = await PayUntilCapturedAsync();

            // Read again and again: the second copy is what the test waits for.
            await Eventually.WaitUntilAsync(async () => (await CapturedTracesAsync())[payment.Id].Count() >= 2, CatchUp);
        }
        finally
        {
            await ExecuteAsync("DROP TRIGGER keep_outbox ON outbox; DROP FUNCTION keep_outbox(); DROP TABLE outbox_kept");
        }

        var message = Assert.Single((await CapturedTracesAsync())[payment.Id].Distinct());
        Assert.Equal(trace.TraceId, message.TraceId);

        // Each time it was published is there to be seen in the trace.
        await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "outbox publish").Count >= 2, CatchUp);
    }

    /// <summary>
    /// The bank and the antifraud refuse about one payment in seven, so the first or the second try is captured as a rule.
    /// Twenty refusals in a row, or a minute without a captured payment, mean that the services are broken, and the test
    /// says what they answered.
    /// </summary>
    private async Task<(ActivityContext Trace, PaymentResponse Payment)> PayUntilCapturedAsync()
    {
        const int attempts = 20;
        var limit = TimeSpan.FromMinutes(1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(limit);

        var statuses = new List<string>(attempts);
        try
        {
            while (statuses.Count < attempts)
            {
                var trace = RecordedSpans.NewTrace();
                var payment = await PayAsync(trace, timeout.Token);
                if (payment.Status == "captured")
                    return (trace, payment);
                statuses.Add(payment.Status);
            }
        }
        catch (OperationCanceledException e) when (timeout.IsCancellationRequested && !Ct.IsCancellationRequested)
        {
            throw new TimeoutException($"No payment was captured in {limit}. {Answers()}", e);
        }

        throw new InvalidOperationException($"No payment was captured in {attempts} attempts. {Answers()}");

        string Answers() => $"Answers: {statuses.Count} [{string.Join(", ", statuses)}]";
    }

    /// <summary>What each message of payments.captured says of its trace, by payment. Reads the whole topic.</summary>
    private async Task<ILookup<Guid, ActivityContext>> CapturedTracesAsync() =>
        (await platform.CapturedMessagesAsync()).ToLookup(
            message => JsonSerializer.Deserialize(message.Value, ContractsJson.Default.PaymentCaptured)!.PaymentId,
            message => MessageTrace.Read(message.Headers));

    private async Task<PaymentResponse> PayAsync(ActivityContext trace, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/payments")
        {
            Content = JsonContent.Create(new CreatePaymentRequest(5_000_000 + Random.Shared.Next(1_000_000), 10000, "RUB")),
        };
        request.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        request.Headers.Add("traceparent", RecordedSpans.TraceParent(trace));
        using var response = await platform.Payments.SendAsync(request, cancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"POST /payments returned {(int)response.StatusCode}");
        return (await response.Content.ReadFromJsonAsync<PaymentResponse>(cancellationToken))!;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var command = platform.PaymentsDb.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }
}
