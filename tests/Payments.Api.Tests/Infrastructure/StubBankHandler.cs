using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// The bank at the other end of HttpClient, under the real resilience pipeline. Retries, timeouts and the circuit
/// breaker all happen above it, so every request that reaches it is one attempt. Answers come from a script,
/// one per request; the last answer repeats.
/// </summary>
public sealed class StubBankHandler : HttpMessageHandler
{
    private readonly Lock gate = new();
    private readonly Queue<Func<BankRequest, CancellationToken, Task<HttpResponseMessage>>> script = new();
    private readonly ConcurrentQueue<BankRequest> requests = new();
    private readonly TaskCompletionSource firstRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Func<BankRequest, CancellationToken, Task<HttpResponseMessage>>? last;

    /// <summary>The requests that reached the bank, in order: one per attempt.</summary>
    public IReadOnlyList<BankRequest> Requests => requests.ToArray();

    /// <summary>Completes when the first request reaches the bank.</summary>
    public Task FirstRequest => firstRequest.Task;

    /// <summary>A decision as the emulator sends it, about the payment it was asked for.</summary>
    public StubBankHandler Decide(string status, string? authorizationCode = "A-123") =>
        Then((request, _) => Task.FromResult(Decision(request.PaymentId, status, authorizationCode)));

    /// <summary>A decision about the given payment, whichever was asked for; null leaves paymentId out.</summary>
    public StubBankHandler DecideFor(string? paymentId, string status) =>
        Then((_, _) => Task.FromResult(Decision(paymentId, status, "A-123")));

    /// <summary>A status without a body: 404, 409, 500, 503...</summary>
    public StubBankHandler Status(HttpStatusCode status) =>
        Then((_, _) => Task.FromResult(new HttpResponseMessage(status)));

    /// <summary>No connection: what HttpClient throws when nothing listens on the bank's port.</summary>
    public StubBankHandler Unreachable() =>
        Then((_, _) => Task.FromException<HttpResponseMessage>(new HttpRequestException("Connection refused")));

    /// <summary>Takes the request and never answers: only a timeout or the caller ends it.</summary>
    public StubBankHandler Hang() =>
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
        firstRequest.TrySetResult();

        Func<BankRequest, CancellationToken, Task<HttpResponseMessage>> answer;
        lock (gate)
        {
            if (script.TryDequeue(out var next))
                last = next;
            answer = last ?? throw new InvalidOperationException("The test gave the bank no answer");
        }

        return await answer(received, cancellationToken);
    }

    private static HttpResponseMessage Decision(string? paymentId, string status, string? authorizationCode)
    {
        var body = new JsonObject { ["status"] = status, ["authorizationCode"] = authorizationCode, ["decidedAt"] = DateTimeOffset.UtcNow };
        if (paymentId is not null)
            body["paymentId"] = paymentId;
        return new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(body) };
    }

    private StubBankHandler Then(Func<BankRequest, CancellationToken, Task<HttpResponseMessage>> answer)
    {
        lock (gate)
            script.Enqueue(answer);
        return this;
    }
}

public sealed record BankRequest(HttpMethod Method, string Path, string? Body)
{
    /// <summary>From the body or, without one, from the path: /v1/authorizations/{paymentId}[/void].</summary>
    public string? PaymentId
    {
        get
        {
            if (Body is null)
                return Path.Split('/')[3];

            using var json = JsonDocument.Parse(Body);
            return json.RootElement.GetProperty("paymentId").GetString();
        }
    }
}
