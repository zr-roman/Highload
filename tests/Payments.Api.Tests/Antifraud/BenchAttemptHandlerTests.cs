using System.Net;
using Payments.Api.Antifraud;

namespace Payments.Api.Tests.Antifraud;

public sealed class BenchAttemptHandlerTests
{
    private sealed class StubHandler(Func<CancellationToken, Task<HttpResponseMessage>> send) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            send(cancellationToken);
    }

    [Fact]
    public async Task Repeated_Send_Preserves_Request_And_Returns_Response()
    {
        var calls = 0;
        using var handler = new BenchAttemptHandler
        {
            InnerHandler = new StubHandler(_ =>
            {
                calls++;
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
            }),
        };
        using var invoker = new HttpMessageInvoker(handler);
        using var request = new HttpRequestMessage(HttpMethod.Post, "http://localhost/check");
        using var first = await invoker.SendAsync(request, TestContext.Current.CancellationToken);
        using var second = await invoker.SendAsync(request, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task Cancellation_Is_Propagated()
    {
        using var handler = new BenchAttemptHandler { InnerHandler = new StubHandler(_ => throw new OperationCanceledException()) };
        using var invoker = new HttpMessageInvoker(handler);
        using var request = new HttpRequestMessage(HttpMethod.Post, "http://localhost/check");
        await Assert.ThrowsAsync<OperationCanceledException>(() => invoker.SendAsync(request, TestContext.Current.CancellationToken));
    }
}
