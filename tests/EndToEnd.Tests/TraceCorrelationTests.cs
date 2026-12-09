using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Http.Json;
using Contracts;
using EndToEnd.Tests.Infrastructure;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace EndToEnd.Tests;

[Collection("Platform")]
public sealed class TraceCorrelationTests(PlatformFixture platform)
{
    [Fact]
    public async Task Payment_And_Replay_Record_The_Same_Payment_Id_On_Their_Server_Traces()
    {
        var stopped = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = stopped.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        var merchant = 4_000_000 + Random.Shared.Next(1_000_000);
        var key = Guid.NewGuid().ToString();
        var trace1 = ActivityTraceId.CreateRandom().ToHexString();
        var trace2 = ActivityTraceId.CreateRandom().ToHexString();
        var first = await PayAsync(merchant, key, trace1);
        var replay = await PayAsync(merchant, key, trace2);

        Assert.Equal(first, replay);
        await Eventually.WaitUntilAsync(() =>
            HasPayment(stopped, trace1, first) && HasPayment(stopped, trace2, first));
    }

    private async Task<Guid> PayAsync(long merchant, string key, string traceId)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/payments")
        {
            Content = JsonContent.Create(new CreatePaymentRequest(merchant, 10000, "RUB")),
        };
        request.Headers.Add("Idempotency-Key", key);
        request.Headers.Add("traceparent", $"00-{traceId}-0123456789abcdef-01");
        using var response = await platform.Payments.SendAsync(request, TestContext.Current.CancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"POST /payments returned {(int)response.StatusCode}");
        return (await response.Content.ReadFromJsonAsync<PaymentResponse>(TestContext.Current.CancellationToken))!.Id;
    }

    private static bool HasPayment(IEnumerable<Activity> stopped, string traceId, Guid paymentId) =>
        stopped.Any(activity => activity.Kind == ActivityKind.Server && activity.TraceId.ToHexString() == traceId &&
            activity.GetTagItem("payment.id")?.ToString() == paymentId.ToString());
}
