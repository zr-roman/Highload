using Microsoft.Extensions.Time.Testing;
using Payments.Api.Telemetry;

namespace Payments.Api.Tests;

public class BackgroundWorkerMetricsTests
{
    [Fact]
    public void Only_The_Current_Leader_Reports_Success_And_Shutdown_Is_Not_A_Loss()
    {
        var clock = new FakeTimeProvider();
        var worker = new BackgroundWorkerMetrics("outbox", clock);
        Assert.Equal(0, worker.Leader.Value);
        worker.Acquired();
        Assert.Equal(1, worker.Leader.Value);
        worker.Completed();
        Assert.Equal(clock.GetUtcNow().ToUnixTimeSeconds(), worker.LastSuccess.Value);
        worker.Released(lost: true);
        worker.Completed(); // a pass finished while draining
        Assert.Equal(0, worker.Leader.Value);
        Assert.Equal(0, worker.LastSuccess.Value);
        worker.Acquired();
        Assert.Equal(0, worker.LastSuccess.Value);
        worker.Released(lost: false);
        Assert.Equal(1, worker.Losses.Value);
    }

    [Fact]
    public void Recovery_Reports_The_Oldest_Of_Three_Queues()
    {
        var clock = new FakeTimeProvider();
        var worker = new BackgroundWorkerMetrics("recovery", clock, 3);
        worker.Acquired();
        var first = clock.GetUtcNow().ToUnixTimeSeconds();
        worker.Completed(0);
        clock.Advance(TimeSpan.FromMinutes(5));
        worker.Completed(1);
        Assert.Equal(0, worker.LastSuccess.Value);
        worker.Completed(2);
        Assert.Equal(first, worker.LastSuccess.Value);
        worker.Completed(0);
        Assert.Equal(first + 300, worker.LastSuccess.Value);
    }
}
