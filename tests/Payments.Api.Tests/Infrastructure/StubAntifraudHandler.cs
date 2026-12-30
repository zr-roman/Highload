using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Nodes;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// The antifraud service at the other end of HttpClient, under the real resilience pipeline: every request that
/// reaches it is one attempt. Answers come from a script, one per request; the last answer repeats.
/// </summary>
public sealed class StubAntifraudHandler : HttpMessageHandler
{
    private readonly Lock gate = new();
    private readonly Queue<Func<BankRequest, CancellationToken, Task<HttpResponseMessage>>> script = new();
    private readonly ConcurrentQueue<BankRequest> requests = new();
    private Func<BankRequest, CancellationToken, Task<HttpResponseMessage>>? last;

    /// <summary>The requests that reached antifraud, in order: one per attempt.</summary>
    public IReadOnlyList<BankRequest> Requests => requests.ToArray();

    /// <summary>A decision as the service sends it, about the payment it was asked for.</summary>
    public StubAntifraudHandler Decide(string decision, double score = 0, string[]? reasons = null, string modelVersion = "rules-2") =>
        Then((request, _) => Task.FromResult(Decision(request.PaymentId, decision, score, reasons, modelVersion)));

    /// <summary>A decision about the given payment, whichever was asked for; null leaves paymentId out.</summary>
    public StubAntifraudHandler DecideFor(string? paymentId, string decision) =>
        Then((_, _) => Task.FromResult(Decision(paymentId, decision)));

    /// <summary>A decision that leaves when the test lets it go, for the boundary between timeouts and contract validation.</summary>
    public StubAntifraudHandler DecideAfter(Task letGo, string decision) => Then(async (request, cancellationToken) =>
    {
        await letGo.WaitAsync(cancellationToken);
        return Decision(request.PaymentId, decision);
    });

    /// <summary>A status with an error body, as the service sends it: 400, 500, 503...</summary>
    public StubAntifraudHandler Status(HttpStatusCode status) =>
        Then((_, _) => Task.FromResult(new HttpResponseMessage(status) { Content = JsonContent.Create(new { error = "stub" }) }));

    /// <summary>Takes the request and never answers: only a timeout or the caller ends it.</summary>
    public StubAntifraudHandler Hang() =>
        Then(async (_, cancellationToken) =>
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new UnreachableException();
        });

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
        var received = new BankRequest(request.Method, request.RequestUri!.AbsolutePath, body);
        requests.Enqueue(received);

        Func<BankRequest, CancellationToken, Task<HttpResponseMessage>> answer;
        lock (gate)
        {
            if (script.TryDequeue(out var next))
                last = next;
            answer = last ?? throw new InvalidOperationException("The test gave antifraud no answer");
        }

        return await answer(received, cancellationToken);
    }

    private static HttpResponseMessage Decision(
        string? paymentId, string decision, double score = 0, string[]? reasons = null, string modelVersion = "rules-2")
    {
        var body = new JsonObject
        {
            ["decision"] = decision,
            ["score"] = score,
            ["reasons"] = new JsonArray([.. (reasons ?? []).Select(reason => JsonValue.Create(reason))]),
            ["modelVersion"] = modelVersion,
        };
        if (paymentId is not null)
            body["paymentId"] = paymentId;
        return new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(body) };
    }

    private StubAntifraudHandler Then(Func<BankRequest, CancellationToken, Task<HttpResponseMessage>> answer)
    {
        lock (gate)
            script.Enqueue(answer);
        return this;
    }
}
