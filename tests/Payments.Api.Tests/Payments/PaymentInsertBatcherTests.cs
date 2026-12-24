using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Payments.Api.Payments;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// The group insert on a real Postgres: every request of a batch gets the answer about its own payment, whatever happens
/// to the others, and nothing is written for a request that got none. The clock is a fake one, so a window stays open
/// until the test moves it.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentInsertBatcherTests(PostgresFixture db) : IAsyncLifetime
{
    private static readonly TimeSpan Window = TimeSpan.FromMilliseconds(2);

    private readonly FakeTimeProvider time = new();
    private readonly PaymentStore store = new(db.DataSource);
    private ServiceProvider? services;
    private MetricCollector<int> batches = null!;
    private MetricCollector<long> overflow = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        if (services is null)
            return;

        await services.GetRequiredService<PaymentInsertBatcher>().StopAsync(CancellationToken.None);
        batches.Dispose();
        overflow.Dispose();
        await services.DisposeAsync();
    }

    [Fact]
    public async Task Payments_Of_One_Window_Are_Written_By_One_Statement()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        var payments = Enumerable.Range(0, 5).Select(_ => NewPayment()).ToList();

        var answers = payments.ConvertAll(payment => Insert(batcher, payment));
        await Task.Delay(100, Ct);
        Assert.DoesNotContain(answers, answer => answer.IsCompleted);      // the window is open
        Assert.Equal(0L, await CountPaymentsAsync());

        await PassWindowAsync([.. answers]);

        Assert.All(await Task.WhenAll(answers), Assert.True);
        Assert.Equal(5, Assert.Single(batches.GetMeasurementSnapshot()).Value);
        Assert.Equal(1L, await ScalarAsync("SELECT count(DISTINCT xmin::text) FROM payments"));     // one transaction
        Assert.Equal(5L, await db.CountPendingAsync(Ct));                  // each with its row for recovery, as when alone
        foreach (var payment in payments)
            Assert.Equal(payment with { CreatedAt = default }, (await store.FindByIdAsync(payment.Id, Ct))! with { CreatedAt = default });
    }

    [Fact]
    public async Task Repeated_Key_Is_Written_Once_Within_A_Batch_And_Between_Batches()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        var first = NewPayment();
        var copy = NewPayment(first.IdempotencyKey);
        var other = NewPayment();
        var otherMerchant = NewPayment(first.IdempotencyKey, merchantId: 43);      // the same key, but not the same payment

        Task<bool>[] batch = [Insert(batcher, first), Insert(batcher, copy), Insert(batcher, other), Insert(batcher, otherMerchant)];
        await PassWindowAsync(batch);
        Assert.Single(new[] { await batch[0], await batch[1] }, inserted => inserted);
        Assert.True(await batch[2]);
        Assert.True(await batch[3]);

        var later = Insert(batcher, NewPayment(first.IdempotencyKey));
        await PassWindowAsync(later);
        Assert.False(await later);

        Assert.Equal(3L, await CountPaymentsAsync());
        Assert.Equal(3L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Row_The_Database_Refuses_Fails_Its_Own_Request_Only()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        var bad = Insert(batcher, NewPayment() with { Amount = 0 });       // the endpoint lets none through: CHECK (amount > 0)
        Task<bool>[] good = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];

        await PassWindowAsync([bad, .. good]);

        Assert.All(await Task.WhenAll(good), Assert.True);
        Assert.Equal(PostgresErrorCodes.CheckViolation, (await Assert.ThrowsAsync<PostgresException>(() => bad)).SqlState);
        Assert.Equal(2L, await CountPaymentsAsync());

        var next = Insert(batcher, NewPayment());                          // the writer has not stopped
        await PassWindowAsync(next);
        Assert.True(await next);
    }

    [Fact]
    public async Task Request_Cancelled_Before_Its_Batch_Is_Not_Written()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        using var client = new CancellationTokenSource();
        var cancelled = Insert(batcher, NewPayment(), client.Token);
        var other = Insert(batcher, NewPayment());

        await client.CancelAsync();
        await PassWindowAsync(cancelled, other);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        Assert.True(await other);
        Assert.Equal(1L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Stop_With_An_Open_Window_Writes_What_Is_Queued_And_Takes_Nothing_More()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        Task<bool>[] queued = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];
        await Task.Delay(100, Ct);

        await batcher.StopAsync(Ct);                                       // the clock stands still: nothing closes the window

        Assert.All(await Task.WhenAll(queued), Assert.True);
        Assert.Equal(2L, await CountPaymentsAsync());
        Assert.False(batcher.TryInsert(NewPayment(), Ct, out _));
    }

    [Fact]
    public async Task Full_Queue_Refuses_At_Once_And_Keeps_What_It_Has()
    {
        var batcher = Batcher(maxBatchSize: 2, queueCapacity: 3);
        Task<bool>[] queued = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];

        Assert.False(batcher.TryInsert(NewPayment(), Ct, out var refused));
        Assert.Null(refused);
        Assert.Equal(1, Assert.Single(overflow.GetMeasurementSnapshot()).Value);

        await batcher.StartAsync(Ct);
        await PassWindowAsync(queued);
        Assert.All(await Task.WhenAll(queued), Assert.True);
        Assert.Equal([2, 1], batches.GetMeasurementSnapshot().Select(batch => batch.Value));   // no batch above the limit
        Assert.Equal(3L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Every_Payment_Of_A_Load_Is_Written_Once_And_Answered()
    {
        var batcher = Batcher(clock: TimeProvider.System);
        await batcher.StartAsync(Ct);
        var written = 0;

        await Parallel.ForEachAsync(Enumerable.Range(0, 2000), new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = Ct },
            async (i, _) =>
            {
                if (await Insert(batcher, NewPayment($"order-{i / 2}")))    // every order comes twice
                    Interlocked.Increment(ref written);
            });

        Assert.Equal(1000, written);
        Assert.Equal(1000L, await CountPaymentsAsync());
        Assert.Equal(1000L, await db.CountPendingAsync(Ct));
        Assert.Equal(2000, batches.GetMeasurementSnapshot().Sum(batch => batch.Value));
        Assert.True(batches.GetMeasurementSnapshot().Count < 1000, $"{batches.GetMeasurementSnapshot().Count} statements for 2000 payments");
    }

    [Fact]
    public async Task Window_Lasts_Milliseconds_And_Not_A_Tick_Of_The_System_Clock()
    {
        // On Windows the timers of .NET go by a tick of 15.6 ms: with them the median would be about 16 ms.
        using var window = new BatchWindow(TimeProvider.System);
        var waits = new List<double>();
        for (var i = 0; i < 101; i++)
        {
            var started = Stopwatch.GetTimestamp();
            await window.WaitAsync(Window, Ct);
            waits.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        waits.Sort();
        TestContext.Current.TestOutputHelper?.WriteLine($"A window of {Window.TotalMilliseconds} ms: median {waits[50]:0.00}, p95 {waits[95]:0.00}");
        Assert.InRange(waits[50], 1, 8);
    }

    private PaymentInsertBatcher Batcher(int maxBatchSize = 100, int queueCapacity = 1000, TimeProvider? clock = null)
    {
        services = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton(store)
            .AddSingleton(clock ?? time)
            .AddSingleton<InsertBatchingMetrics>()
            .AddSingleton<PaymentInsertBatcher>()
            .AddSingleton(Options.Create(new InsertBatchingOptions
            {
                Enabled = true,
                Window = Window,
                MaxBatchSize = maxBatchSize,
                QueueCapacity = queueCapacity,
            }))
            .BuildServiceProvider();

        var meterFactory = services.GetRequiredService<IMeterFactory>();
        batches = new MetricCollector<int>(meterFactory, PaymentsMetrics.MeterName, "payments.insert.batch.size");
        overflow = new MetricCollector<long>(meterFactory, PaymentsMetrics.MeterName, "payments.insert.overflow");
        return services.GetRequiredService<PaymentInsertBatcher>();
    }

    private static Task<bool> Insert(PaymentInsertBatcher batcher, Payment payment, CancellationToken? cancellationToken = null)
    {
        Assert.True(batcher.TryInsert(payment, cancellationToken ?? Ct, out var inserted));
        return inserted;
    }

    // The writer may not have opened its window yet when the clock moves the first time: until the answers are there.
    private Task PassWindowAsync(params Task[] answers) => Eventually.WaitUntilAsync(() =>
    {
        time.Advance(Window);
        return answers.All(answer => answer.IsCompleted);
    });

    private static Payment NewPayment(string? key = null, long merchantId = 42) => new(
        Guid.CreateVersion7(), merchantId, key ?? Guid.NewGuid().ToString(), RequestHash: "test", Amount: 150_000, Currency: "RUB",
        Fee: null, PaymentStatus.Created, CreatedAt: default);

    private Task<long> CountPaymentsAsync() => ScalarAsync("SELECT count(*) FROM payments");

    private async Task<long> ScalarAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }
}
