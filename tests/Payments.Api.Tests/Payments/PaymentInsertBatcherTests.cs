using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Configuration;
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
    private readonly List<IAsyncDisposable> cleanup = [];
    private ServiceProvider services = null!;
    private MetricCollector<int> batches = null!;
    private MetricCollector<double> waits = null!;
    private MetricCollector<long> overflow = null!;
    private MetricCollector<long> split = null!;
    private MetricCollector<long> outcomeUnknown = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        cleanup.Reverse();
        foreach (var used in cleanup)
            await used.DisposeAsync();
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
        await batches.WaitForMeasurementsAsync(1, Ct);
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
        Assert.Equal(1, Assert.Single(split.GetMeasurementSnapshot()).Value);
        Assert.Empty(batches.GetMeasurementSnapshot());                    // no batch was written

        var next = Insert(batcher, NewPayment());                          // the writer has not stopped
        await PassWindowAsync(next);
        Assert.True(await next);
    }

    [Fact]
    public async Task Payments_Of_A_Split_Batch_Wait_Until_Their_Own_Statements()
    {
        var batcher = Batcher();
        await batcher.StartAsync(Ct);
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await other.BeginTransactionAsync(Ct);
        await using (var hold = new NpgsqlCommand("""
            INSERT INTO payments (id, merchant_id, idempotency_key, request_hash, amount, currency, status)
            VALUES (gen_random_uuid(), 42, '2-held', 'test', 1, 'RUB', 'created')
            """, other, transaction))
            await hold.ExecuteNonQueryAsync(Ct);

        var bad = Insert(batcher, NewPayment("1-bad") with { Amount = 0 });     // the batch fails on it and never comes to the held key
        var held = Insert(batcher, NewPayment("2-held"));
        var last = Insert(batcher, NewPayment("3-last"));
        await PassWindowAsync(bad);
        await Eventually.WaitUntilAsync(async () => await ScalarAsync(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO payments%' AND pid <> pg_backend_pid()") == 1);
        time.Advance(TimeSpan.FromSeconds(5));
        await transaction.RollbackAsync(Ct);

        Assert.True(await held);
        Assert.True(await last);
        await Assert.ThrowsAsync<PostgresException>(() => bad);
        await waits.WaitForMeasurementsAsync(3, Ct);
        var recorded = waits.GetMeasurementSnapshot().Select(wait => wait.Value).ToList();
        Assert.All(recorded[..2], wait => Assert.InRange(wait, 0, 1000));
        Assert.InRange(recorded[2], 5000, 6000);                           // it stood behind the held one
    }

    [Fact]
    public async Task Batch_Of_One_The_Database_Refuses_Is_Not_Sent_Again()
    {
        var proxy = Proxy();
        var batcher = Batcher(options => options.MaxBatchSize = 1, through: proxy);
        await batcher.StartAsync(Ct);
        var written = NewPayment();
        Assert.NotNull(await store.TryInsertAsync(written, Ct));
        proxy.LoseAnswersTo("VALUES ($1, $2");                             // the insert of one payment, if there is any

        var bad = Insert(batcher, NewPayment() with { Amount = 0 });
        var again = Insert(batcher, written with { IdempotencyKey = "another" });       // refused by the id, and not by the key

        await PassWindowAsync(bad, again);
        await Assert.ThrowsAsync<PostgresException>(() => bad);
        Assert.False(await again);
        Assert.Equal(0, proxy.Lost);
        Assert.Empty(split.GetMeasurementSnapshot());
    }

    [Fact]
    public async Task Group_Insert_Switched_Off_Takes_Nothing()
    {
        var batcher = Batcher(options => options.Enabled = false);

        Assert.False(batcher.TryInsert(NewPayment(), Ct, out _));
        await batcher.StartAsync(Ct);
        Assert.False(batcher.TryInsert(NewPayment(), Ct, out _));
    }

    [Fact]
    public async Task Answer_Lost_For_A_Whole_Batch_Leaves_Every_Request_With_Its_Own_Payment()
    {
        var proxy = Proxy();
        var batcher = Batcher(through: proxy);
        var intake = services.GetRequiredService<PaymentIntake>();
        await batcher.StartAsync(Ct);
        var paid = NewPayment();                                           // there before the batch
        Assert.NotNull(await store.TryInsertAsync(paid, Ct));
        var first = NewPayment();
        var copy = NewPayment(first.IdempotencyKey);
        var other = NewPayment();
        proxy.LoseAnswersTo("INSERT INTO payments");

        Task<Intake>[] requests = [.. new[] { first, copy, other, NewPayment(paid.IdempotencyKey) }.Select(payment => intake.TakeAsync(payment, Ct))];
        await PassWindowAsync(requests);
        var taken = await Task.WhenAll(requests);

        Assert.Equal(1, proxy.Lost);
        Assert.Equal(1, Assert.Single(outcomeUnknown.GetMeasurementSnapshot()).Value);      // once for the batch
        var own = Assert.Single(taken[..2], intake => intake.Result == IntakeResult.Own);
        var repeat = Assert.Single(taken[..2], intake => intake.Result == IntakeResult.Existing);
        Assert.Equal(own.Payment!.Id, repeat.Payment!.Id);
        Assert.Equal((IntakeResult.Own, other.Id), (taken[2].Result, taken[2].Payment!.Id));
        Assert.Equal((IntakeResult.Existing, paid.Id), (taken[3].Result, taken[3].Payment!.Id));
        Assert.Equal(3L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Both_Answers_Lost_Are_An_Error_For_The_Whole_Batch_And_The_Writer_Goes_On()
    {
        var proxy = Proxy();
        var batcher = Batcher(through: proxy);
        await batcher.StartAsync(Ct);
        proxy.LoseAnswersTo("INSERT INTO payments", count: 2);

        Task<bool>[] failed = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];
        await PassWindowAsync(failed);

        foreach (var answer in failed)
            await Assert.ThrowsAsync<NpgsqlException>(() => answer);
        Assert.Equal(2, proxy.Lost);
        Assert.Equal(1, Assert.Single(outcomeUnknown.GetMeasurementSnapshot()).Value);
        Assert.Empty(batches.GetMeasurementSnapshot());

        var next = Insert(batcher, NewPayment());
        await PassWindowAsync(next);
        Assert.True(await next);
    }

    [Fact]
    public async Task Answer_Lost_After_A_Split_Does_Not_Fail_A_Good_Payment()
    {
        var proxy = Proxy();
        var batcher = Batcher(through: proxy);
        var intake = services.GetRequiredService<PaymentIntake>();
        await batcher.StartAsync(Ct);
        proxy.LoseAnswersTo("VALUES ($1, $2");                             // the insert of one payment, not of the batch
        var good = NewPayment();

        var request = intake.TakeAsync(good, Ct);
        var bad = Insert(batcher, NewPayment() with { Amount = 0 });
        await PassWindowAsync(request, bad);

        Assert.Equal(1, proxy.Lost);
        Assert.Equal((IntakeResult.Own, good.Id), ((await request).Result, (await request).Payment!.Id));
        await Assert.ThrowsAsync<PostgresException>(() => bad);
        Assert.Equal(1L, await CountPaymentsAsync());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Attempts_At_One_Payment_At_Once_Write_It_Once_And_None_Fails(bool batching)
    {
        // As a retry that comes while the statement without an answer is still running on the server. The insert may then
        // meet its own id, which ON CONFLICT does not look at.
        var attempts = Enumerable.Range(0, 4).Select(_ =>
        {
            var batcher = Batcher(options => (options.Window, options.MaxBatchSize) = (TimeSpan.Zero, 1), TimeProvider.System);
            var inserter = services.GetRequiredService<PaymentInserter>();
            return (Batcher: batcher, Insert: batching ? payment => Insert(batcher, payment) : (Func<Payment, Task<bool>>)(async payment => await inserter.TryInsertAsync(payment, Ct) is not null));
        }).ToList();
        foreach (var attempt in attempts)
            await attempt.Batcher.StartAsync(Ct);

        for (var i = 0; i < 100; i++)
        {
            var payment = NewPayment();
            var written = await Task.WhenAll(attempts.Select(attempt => Task.Run(() => attempt.Insert(payment), Ct)));
            Assert.Single(written, inserted => inserted);
        }

        Assert.Equal(100L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Writer_That_Dies_Fails_All_Who_Wait_And_Takes_Nothing_More()
    {
        var batcher = Batcher(clock: new BrokenClock());                   // it cannot wait for a window
        Task<bool>[] waiting = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];

        await batcher.StartAsync(Ct);

        foreach (var answer in waiting)
            await Assert.ThrowsAsync<InvalidOperationException>(() => answer.WaitAsync(TimeSpan.FromSeconds(10), Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => batcher.ExecuteTask!);    // and the host hears of it
        Assert.False(batcher.TryInsert(NewPayment(), Ct, out _));
        Assert.Equal(0L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Rows_Of_A_Batch_Are_Written_In_The_Order_Of_Their_Keys()
    {
        // Two instances that take their common keys in a different order would wait for each other.
        var batch = Enumerable.Range(0, 100).Select(i => NewPayment($"order-{i}", merchantId: i % 7)).ToArray();
        Random.Shared.Shuffle(batch);

        await store.InsertBatchAsync(batch, Ct);

        Assert.Equal(1L, await ScalarAsync("""
            SELECT count(*) FROM (
                SELECT array_agg(id ORDER BY ctid) AS written, array_agg(id ORDER BY merchant_id, idempotency_key) AS sorted FROM payments
            ) AS batch WHERE written = sorted
            """));
    }

    [Fact]
    public async Task Batches_With_Common_Keys_Do_Not_Block_Each_Other_For_Good()
    {
        for (var round = 0; round < 20; round++)
        {
            // The same keys on two instances, in a different order; a deadlock is an error of one of the two.
            var one = Enumerable.Range(0, 100).Select(i => NewPayment($"round-{round}-{i}")).ToArray();
            var two = Enumerable.Range(0, 100).Select(i => NewPayment($"round-{round}-{99 - i}")).ToArray();

            var written = await Task.WhenAll(
                Task.Run(() => store.InsertBatchAsync(one, Ct), Ct), Task.Run(() => store.InsertBatchAsync(two, Ct), Ct));

            Assert.Equal(100, written.Sum(rows => rows.Count));
        }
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
    public async Task Request_Cancelled_Already_Takes_No_Place_In_The_Queue()
    {
        var batcher = Batcher(options => (options.MaxBatchSize, options.QueueCapacity) = (1, 1));
        var cancelled = Insert(batcher, NewPayment(), new CancellationToken(canceled: true));

        Assert.True(cancelled.IsCanceled);                                 // at once: the writer has not even started
        var live = Insert(batcher, NewPayment());

        await batcher.StartAsync(Ct);
        await PassWindowAsync(live);
        Assert.True(await live);
        Assert.Equal(1L, await CountPaymentsAsync());
    }

    [Fact]
    public async Task Without_A_Window_Payments_Are_Written_As_They_Come()
    {
        var batcher = Batcher(options => options.Window = TimeSpan.Zero);
        await batcher.StartAsync(Ct);

        Assert.True(await Insert(batcher, NewPayment()).WaitAsync(TimeSpan.FromSeconds(10), Ct));      // the clock stands still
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
        var batcher = Batcher(options => (options.MaxBatchSize, options.QueueCapacity) = (2, 3));
        using var depth = Collect<int>("payments.insert.queue.depth");
        Task<bool>[] queued = [Insert(batcher, NewPayment()), Insert(batcher, NewPayment()), Insert(batcher, NewPayment())];

        Assert.False(batcher.TryInsert(NewPayment(), Ct, out var refused));
        Assert.Null(refused);
        Assert.Equal(1, Assert.Single(overflow.GetMeasurementSnapshot()).Value);
        depth.RecordObservableInstruments();
        Assert.Equal(3, depth.LastMeasurement!.Value);

        await batcher.StartAsync(Ct);
        await PassWindowAsync(queued);
        Assert.All(await Task.WhenAll(queued), Assert.True);
        await batches.WaitForMeasurementsAsync(2, Ct);
        depth.RecordObservableInstruments();
        Assert.Equal(0, depth.LastMeasurement!.Value);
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
        await Eventually.WaitUntilAsync(() => batches.GetMeasurementSnapshot().Sum(batch => batch.Value) == 2000);
        Assert.True(batches.GetMeasurementSnapshot().Count < 1000, $"{batches.GetMeasurementSnapshot().Count} statements for 2000 payments");
    }

    [Fact]
    public async Task Window_Lasts_Milliseconds_And_Not_A_Tick_Of_The_System_Clock()
    {
        // On Windows the timers of .NET go by a tick of 15.6 ms: with them the median would be about 16 ms.
        using var window = new BatchWindow(Window, TimeProvider.System);
        var waits = new List<double>();
        for (var i = 0; i < 101; i++)
        {
            var started = Stopwatch.GetTimestamp();
            await window.WaitAsync(Window, Ct);
            waits.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        waits.Sort();
        TestContext.Current.TestOutputHelper?.WriteLine($"A window of {Window.TotalMilliseconds} ms: median {waits[50]:0.00}, p95 {waits[95]:0.00}");
        Assert.InRange(waits[50], 1, 12);                                  // wide enough for a busy laptop, and below a tick
    }

    [Fact]
    public async Task Cancelled_Window_Ends_At_Once_And_The_Next_One_Lasts_Its_Time()
    {
        // The real clock: on Windows this is the timer of the system, which a stop has to interrupt as well.
        using var window = new BatchWindow(TimeSpan.FromMinutes(1), TimeProvider.System);
        using var stop = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await window.WaitAsync(TimeSpan.FromMinutes(1), stop.Token).WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await window.WaitAsync(TimeSpan.FromMinutes(1), stop.Token).WaitAsync(TimeSpan.FromSeconds(10), Ct);     // cancelled before it began

        var started = Stopwatch.GetTimestamp();
        await window.WaitAsync(TimeSpan.FromMilliseconds(100), Ct);
        Assert.InRange(Stopwatch.GetElapsedTime(started).TotalMilliseconds, 90, 5000);
    }

    [Theory]
    [InlineData("00:00:00", 1, 1, true)]                                   // no window, no batches
    [InlineData("00:00:00.050", 100, 100, true)]
    [InlineData("-00:00:00.001", 100, 1000, false)]
    [InlineData("00:00:00.051", 100, 1000, false)]
    [InlineData("00:00:00.002", 0, 1000, false)]
    [InlineData("00:00:00.002", 100, 99, false)]                           // a batch would never be full
    public void Settings_Out_Of_Range_Stop_The_Service_At_Start(string window, int maxBatchSize, int queueCapacity, bool valid)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["InsertBatching:Window"] = window,
            ["InsertBatching:MaxBatchSize"] = $"{maxBatchSize}",
            ["InsertBatching:QueueCapacity"] = $"{queueCapacity}",
        }).Build();
        using var provider = new ServiceCollection().AddPaymentIntake(configuration.GetSection("InsertBatching")).BuildServiceProvider();

        var error = Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);    // what the host calls first

        Assert.Equal(valid, error is null);
        if (!valid)
            Assert.IsType<OptionsValidationException>(error);
    }

    // An instance of the service, as far as the insert goes; the fields are of the last one made.
    private PaymentInsertBatcher Batcher(Action<InsertBatchingOptions>? configure = null, TimeProvider? clock = null, LossyProxy? through = null)
    {
        var options = new InsertBatchingOptions { Enabled = true, Window = Window };
        configure?.Invoke(options);
        var collection = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton(clock ?? time)
            .AddPaymentIntake(new ConfigurationBuilder().Build().GetSection("InsertBatching"))
            .AddSingleton(Options.Create(options));
        if (through is null)
            collection.AddSingleton(store);
        else
            collection.AddSingleton(_ => NpgsqlDataSource.Create(through.ConnectionString)).AddSingleton<PaymentStore>();

        services = collection.BuildServiceProvider();
        cleanup.Add(services);
        batches = Collect<int>("payments.insert.batch.size");
        waits = Collect<double>("payments.insert.wait");
        overflow = Collect<long>("payments.insert.overflow");
        split = Collect<long>("payments.insert.split");
        outcomeUnknown = Collect<long>("payments.insert.outcome_unknown");
        var batcher = services.GetRequiredService<PaymentInsertBatcher>();
        cleanup.Add(new Stop(batcher));
        return batcher;
    }

    private MetricCollector<T> Collect<T>(string instrument) where T : struct =>
        new(services.GetRequiredService<IMeterFactory>(), PaymentsMetrics.MeterName, instrument);

    private LossyProxy Proxy()
    {
        var proxy = new LossyProxy(db.ConnectionString);
        cleanup.Add(proxy);
        return proxy;
    }

    private sealed class Stop(PaymentInsertBatcher batcher) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await batcher.StopAsync(CancellationToken.None);
    }

    /// <summary>
    /// No timer of it works. And its time stands still: a writer that starts late would find the window over already, and
    /// would not need a timer.
    /// </summary>
    private sealed class BrokenClock : TimeProvider
    {
        public override long GetTimestamp() => 0;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            throw new InvalidOperationException("No timer");
    }

    private static async Task<bool> Insert(PaymentInsertBatcher batcher, Payment payment, CancellationToken? cancellationToken = null)
    {
        Assert.True(batcher.TryInsert(payment, cancellationToken ?? Ct, out var inserted));
        return await inserted is not null;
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
