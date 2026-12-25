using System.Diagnostics.Metrics;
using System.Text.Json;
using Contracts;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Payments;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// The transitions to 'authorized' and 'captured' with the group write on, on a real Postgres: a payment ends as it would
/// with a statement of its own, whatever happens to the others of its batch, and it never waits for them. What the tests
/// queue before the writers start is one batch.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentTransitionsTests(PostgresFixture db) : IAsyncLifetime
{
    private const string AuthorizedBatch = "WHERE id = ANY($1) AND status = 'created'";
    private const string CapturedBatch = "SELECT $4, message_key";
    private const string CapturedAlone = "WHERE id = $1 AND status = 'authorized'";
    private const long Fee = 3000;
    private const long RefusedFee = 1_000_000;
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(10);

    private readonly PaymentStore store = new(db.DataSource);
    private readonly List<IAsyncDisposable> cleanup = [];
    private ServiceProvider services = null!;
    private PaymentTransitions transitions = null!;
    private MetricCollector<int> batches = null!;
    private MetricCollector<long> outcomeUnknown = null!;
    private MetricCollector<long> alone = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        cleanup.Reverse();
        foreach (var used in cleanup)
            await used.DisposeAsync();
    }

    [Theory]
    [InlineData(PaymentStatus.Authorized)]
    [InlineData(PaymentStatus.Captured)]
    public async Task Transitions_That_Have_Gathered_Are_Written_By_One_Statement(PaymentStatus to)
    {
        Build();
        var ids = await PaymentsBeforeAsync(to, 5);

        var written = ids.ConvertAll(id => WriteAsync(id, to));
        await StartWritersAsync();

        Assert.All(await Task.WhenAll(written), Assert.True);
        Assert.Equal([5], Sizes(batches, to));
        Assert.Empty(alone.GetMeasurementSnapshot());
        Assert.Equal(1L, await ScalarAsync("SELECT count(DISTINCT xmin::text) FROM payments"));     // one transaction
        Assert.Equal(5L, await CountAsync(to));
        Assert.Equal(to == PaymentStatus.Captured ? 0L : 5L, await db.CountPendingAsync(Ct));       // 'authorized' is not final
    }

    [Fact]
    public async Task Captures_Of_A_Batch_Have_Each_Its_Own_Fee_And_Event()
    {
        Build();
        var ids = await PaymentsBeforeAsync(PaymentStatus.Captured, 3);

        var written = ids.Select((id, i) => transitions.CaptureAsync(id, fee: 100 + i, messageKey: $"key-{i}", SagaPath.Request, Ct)).ToList();
        await StartWritersAsync();

        Assert.All(await Task.WhenAll(written), Assert.True);
        var events = await db.OutboxAsync(Topics.PaymentsCaptured, Ct);
        Assert.Equal(3, events.Count);
        for (var i = 0; i < 3; i++)
        {
            Assert.Equal(100 + i, await db.GetFeeAsync(ids[i], Ct));
            var payload = Assert.Single(events, e => e.Key == $"key-{i}").Payload;
            Assert.Equal(await db.CapturedFromRowAsync(ids[i], Ct), JsonSerializer.Deserialize(payload, ContractsJson.Default.PaymentCaptured));
        }
    }

    [Theory]
    [InlineData(PaymentStatus.Authorized, false)]
    [InlineData(PaymentStatus.Authorized, true)]
    [InlineData(PaymentStatus.Captured, false)]
    [InlineData(PaymentStatus.Captured, true)]
    public async Task Held_Row_Keeps_Only_Its_Own_Payment_Waiting(PaymentStatus to, bool movedOn)
    {
        Build();
        var ids = await PaymentsBeforeAsync(to, 3);
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await other.BeginTransactionAsync(Ct);
        await using (var hold = new NpgsqlCommand("UPDATE payments SET status = 'voided' WHERE id = $1", other, transaction))
        {
            hold.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = ids[0] });
            await hold.ExecuteNonQueryAsync(Ct);
        }

        var held = WriteAsync(ids[0], to);
        var others = Task.WhenAll(WriteAsync(ids[1], to), WriteAsync(ids[2], to));
        await StartWritersAsync();

        Assert.All(await others.WaitAsync(Soon, Ct), Assert.True);
        Assert.False(held.IsCompleted);                                    // its own statement waits for the other transaction
        var next = Assert.Single(await PaymentsBeforeAsync(to, 1));
        Assert.True(await WriteAsync(next, to).WaitAsync(Soon, Ct));       // the writer does not

        if (movedOn)
            await transaction.CommitAsync(Ct);
        else
            await transaction.RollbackAsync(Ct);

        Assert.Equal(!movedOn, await held.WaitAsync(Soon, Ct));
        Assert.Equal(movedOn ? "voided" : InDatabase(to), await db.GetStatusAsync(ids[0], Ct));
        Assert.Equal(to == PaymentStatus.Captured ? movedOn ? 3 : 4 : 0, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(movedOn ? 0 : 1, alone.GetMeasurementSnapshot().Count);        // only what the saga wrote itself
    }

    [Theory]
    [InlineData(PaymentStatus.Authorized, AuthorizedBatch)]
    [InlineData(PaymentStatus.Captured, CapturedBatch)]
    public async Task Answer_Lost_For_A_Whole_Batch_Leaves_Every_Payment_To_Its_Saga(PaymentStatus to, string statement)
    {
        var proxy = Proxy();
        Build(through: proxy);
        var ids = await PaymentsBeforeAsync(to, 5);
        await db.SetStatusAsync(ids[4], "voided", Ct);                     // moved on before the batch: not its saga's any more
        proxy.LoseAnswersTo(statement);

        var written = ids.ConvertAll(id => WriteAsync(id, to));
        await StartWritersAsync();

        var answers = await Task.WhenAll(written);
        Assert.Equal([true, true, true, true, false], answers);
        Assert.Equal(1, proxy.Lost);
        Assert.Equal(1, Assert.Single(outcomeUnknown.GetMeasurementSnapshot()).Value);              // once for the batch
        Assert.Empty(alone.GetMeasurementSnapshot());                      // the batch has written them, and not the sagas
        Assert.Equal(4L, await CountAsync(to));
        Assert.Equal(to == PaymentStatus.Captured ? 4 : 0, await db.CountOutboxAsync(Ct));          // no event twice
    }

    [Fact]
    public async Task Both_Answers_Lost_Are_An_Error_For_The_Whole_Batch_And_The_Writer_Goes_On()
    {
        var proxy = Proxy();
        Build(through: proxy);
        var ids = await PaymentsBeforeAsync(PaymentStatus.Authorized, 4);
        proxy.LoseAnswersTo(AuthorizedBatch, count: 2);

        var failed = ids[..3].ConvertAll(id => WriteAsync(id, PaymentStatus.Authorized));
        await StartWritersAsync();

        foreach (var answer in failed)
            await Assert.ThrowsAsync<NpgsqlException>(() => answer);
        Assert.Equal(2, proxy.Lost);
        Assert.True(await WriteAsync(ids[3], PaymentStatus.Authorized));
    }

    [Fact]
    public async Task Row_The_Database_Refuses_Fails_Its_Own_Payment_Only()
    {
        Build();
        await RefuseTheFeeAsync();
        var ids = await PaymentsBeforeAsync(PaymentStatus.Captured, 3);

        var bad = transitions.CaptureAsync(ids[0], RefusedFee, messageKey: "42", SagaPath.Request, Ct);
        var good = Task.WhenAll(WriteAsync(ids[1], PaymentStatus.Captured), WriteAsync(ids[2], PaymentStatus.Captured));
        await StartWritersAsync();

        Assert.All(await good, Assert.True);
        Assert.Equal(PostgresErrorCodes.CheckViolation, (await Assert.ThrowsAsync<PostgresException>(() => bad)).SqlState);
        Assert.Equal("authorized", await db.GetStatusAsync(ids[0], Ct));   // recovery takes it from here
        Assert.Equal(2L, await db.CountOutboxAsync(Ct));
        Assert.Empty(batches.GetMeasurementSnapshot());                    // no batch was written
        Assert.Equal(2, alone.GetMeasurementSnapshot().Count);             // the good ones
    }

    [Fact]
    public async Task Batch_Of_One_The_Database_Refuses_Is_Not_Sent_Again()
    {
        var proxy = Proxy();
        Build(through: proxy);
        await RefuseTheFeeAsync();
        var id = Assert.Single(await PaymentsBeforeAsync(PaymentStatus.Captured, 1));
        proxy.LoseAnswersTo(CapturedAlone);                                // the statement for one payment, if there is any

        var bad = transitions.CaptureAsync(id, RefusedFee, messageKey: "42", SagaPath.Request, Ct);
        await StartWritersAsync();

        Assert.Equal(PostgresErrorCodes.CheckViolation, (await Assert.ThrowsAsync<PostgresException>(() => bad)).SqlState);
        Assert.Equal(0, proxy.Lost);
        Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));
    }

    [Fact]
    public async Task Batch_Has_No_More_Payments_Than_Its_Limit()
    {
        Build(options => options.MaxBatchSize = 2);
        var ids = await PaymentsBeforeAsync(PaymentStatus.Authorized, 5);

        var written = ids.ConvertAll(id => WriteAsync(id, PaymentStatus.Authorized));
        await StartWritersAsync();

        Assert.All(await Task.WhenAll(written), Assert.True);
        Assert.Equal([2, 2, 1], Sizes(batches, PaymentStatus.Authorized));
    }

    [Theory]
    [InlineData(true, SagaPath.Recovery)]
    [InlineData(false, SagaPath.Request)]
    public async Task Recovery_And_A_Service_With_The_Group_Write_Off_Write_Every_Payment_Alone(bool enabled, SagaPath path)
    {
        Build(options => options.Enabled = enabled);
        var id = Assert.Single(await PaymentsBeforeAsync(PaymentStatus.Authorized, 1));

        // The writers are not running: whatever went into a batch would wait for them.
        Assert.True(await WriteAsync(id, PaymentStatus.Authorized, path).WaitAsync(Soon, Ct));
        Assert.True(await WriteAsync(id, PaymentStatus.Captured, path).WaitAsync(Soon, Ct));

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
        Assert.Empty(alone.GetMeasurementSnapshot());                      // left out by no batch
    }

    [Fact]
    public async Task Stop_Writes_What_Is_Queued_And_Later_Sagas_Write_Alone()
    {
        Build();
        var ids = await PaymentsBeforeAsync(PaymentStatus.Authorized, 4);
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await other.BeginTransactionAsync(Ct);
        await using (var hold = new NpgsqlCommand("LOCK TABLE payments IN SHARE ROW EXCLUSIVE MODE", other, transaction))
            await hold.ExecuteNonQueryAsync(Ct);

        await StartWritersAsync();
        var first = WriteAsync(ids[0], PaymentStatus.Authorized);
        await Eventually.WaitUntilAsync(async () => await ScalarAsync(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%SKIP LOCKED%' AND pid <> pg_backend_pid()") == 1);
        Task<bool>[] queued = [WriteAsync(ids[1], PaymentStatus.Authorized), WriteAsync(ids[2], PaymentStatus.Authorized)];
        var stop = StopWritersAsync();
        await transaction.RollbackAsync(Ct);
        await stop.WaitAsync(Soon, Ct);

        Assert.All(await Task.WhenAll([first, .. queued]).WaitAsync(Soon, Ct), Assert.True);
        Assert.True(await WriteAsync(ids[3], PaymentStatus.Authorized).WaitAsync(Soon, Ct));
        Assert.Equal([1, 2], Sizes(batches, PaymentStatus.Authorized));    // the late one is in none
    }

    [Fact]
    public async Task Writer_That_Dies_Fails_Those_Who_Wait_And_Later_Sagas_Write_Alone()
    {
        var clock = new ClockThatBreaks();
        Build(clock: clock);
        var ids = await PaymentsBeforeAsync(PaymentStatus.Authorized, 3);
        var waiting = ids[..2].ConvertAll(id => WriteAsync(id, PaymentStatus.Authorized));

        clock.IsBroken = true;                                             // the writer cannot tell how long they waited
        await StartWritersAsync();

        foreach (var answer in waiting)
            await Assert.ThrowsAsync<InvalidOperationException>(() => answer.WaitAsync(Soon, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => services.GetRequiredService<AuthorizedBatcher>().ExecuteTask!);   // the host hears of it
        clock.IsBroken = false;
        Assert.True(await WriteAsync(ids[2], PaymentStatus.Authorized).WaitAsync(Soon, Ct));
    }

    [Fact]
    public async Task Request_And_Recovery_At_One_Payment_Leave_It_With_One_Outcome_And_One_Event()
    {
        Build();
        await StartWritersAsync();

        for (var round = 0; round < 20; round++)
        {
            // Recovery against the writers: it gives up on payments the bank approves at that moment, and it captures
            // payments the requests are about to capture.
            var approved = await PaymentsBeforeAsync(PaymentStatus.Authorized, 20);
            var allowed = await PaymentsBeforeAsync(PaymentStatus.Captured, 20);

            var authorized = Task.WhenAll(approved.Select(id => Task.Run(() => WriteAsync(id, PaymentStatus.Authorized), Ct)));
            var reversed = Task.WhenAll(approved.Select(id => Task.Run(() => store.MarkReversedAsync(id, "42", Ct), Ct)));
            var captured = Task.WhenAll(allowed.Select(id => Task.Run(() => WriteAsync(id, PaymentStatus.Captured), Ct)));
            var recovered = Task.WhenAll(allowed.Select(id => Task.Run(() => WriteAsync(id, PaymentStatus.Captured, SagaPath.Recovery), Ct)));
            await Task.WhenAll(authorized, reversed, captured, recovered).WaitAsync(Soon, Ct);

            for (var i = 0; i < 20; i++)
            {
                Assert.NotEqual((await authorized)[i], (await reversed)[i]);
                Assert.Equal((await authorized)[i] ? "authorized" : "voided", await db.GetStatusAsync(approved[i], Ct));
                Assert.NotEqual((await captured)[i], (await recovered)[i]);
            }

            Assert.Equal(20L * (round + 1), await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
            Assert.Equal((await reversed).Count(won => won), await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
            await ExecuteAsync("DELETE FROM outbox WHERE topic = 'payments.finalized'");
        }
    }

    [Theory]
    [InlineData("1", true)]
    [InlineData("0", false)]
    public void Settings_Out_Of_Range_Stop_The_Service_At_Start(string maxBatchSize, bool valid)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["TransitionBatching:MaxBatchSize"] = maxBatchSize }).Build();
        using var provider = new ServiceCollection().AddPaymentTransitions(configuration.GetSection("TransitionBatching")).BuildServiceProvider();

        var error = Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);    // what the host calls first

        Assert.Equal(valid, error is null);
        if (!valid)
            Assert.IsType<OptionsValidationException>(error);
    }

    // The transitions of an instance of the service; its writers are not started yet.
    private void Build(Action<TransitionBatchingOptions>? configure = null, TimeProvider? clock = null, LossyProxy? through = null)
    {
        var options = new TransitionBatchingOptions { Enabled = true };
        configure?.Invoke(options);
        var collection = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton(clock ?? TimeProvider.System)
            .AddPaymentTransitions()
            .AddSingleton(Options.Create(options));
        if (through is null)
            collection.AddSingleton(store);
        else
            collection.AddSingleton(_ => NpgsqlDataSource.Create(through.ConnectionString)).AddSingleton<PaymentStore>();

        services = collection.BuildServiceProvider();
        cleanup.Add(services);
        transitions = services.GetRequiredService<PaymentTransitions>();
        batches = Collect<int>("payments.transition.batch.size");
        outcomeUnknown = Collect<long>("payments.transition.outcome_unknown");
        alone = Collect<long>("payments.transition.alone");
    }

    private MetricCollector<T> Collect<T>(string instrument) where T : struct =>
        new(services.GetRequiredService<IMeterFactory>(), PaymentsMetrics.MeterName, instrument);

    private LossyProxy Proxy()
    {
        var proxy = new LossyProxy(db.ConnectionString);
        cleanup.Add(proxy);
        return proxy;
    }

    // As the host does it.
    private async Task StartWritersAsync()
    {
        cleanup.Add(new AtTheEnd(StopWritersAsync));
        foreach (var writer in services.GetServices<IHostedService>())
            await writer.StartAsync(Ct);
    }

    private async Task StopWritersAsync()
    {
        using var limit = new CancellationTokenSource(Soon);
        foreach (var writer in services.GetServices<IHostedService>().Reverse())
            await writer.StopAsync(limit.Token);
    }

    private Task<bool> WriteAsync(Guid id, PaymentStatus to, SagaPath path = SagaPath.Request) => to == PaymentStatus.Authorized
        ? transitions.AuthorizeAsync(id, path, Ct)
        : transitions.CaptureAsync(id, Fee, messageKey: "42", path, Ct);

    // Until the test ends, the database takes no payment with RefusedFee.
    private async Task RefuseTheFeeAsync()
    {
        await ExecuteAsync($"ALTER TABLE payments ADD CONSTRAINT refused_by_test CHECK (fee <> {RefusedFee})");
        cleanup.Add(new AtTheEnd(() => ExecuteAsync("ALTER TABLE payments DROP CONSTRAINT refused_by_test")));
    }

    // Payments in the source status of the transition.
    private async Task<List<Guid>> PaymentsBeforeAsync(PaymentStatus to, int count)
    {
        var ids = new List<Guid>();
        for (var i = 0; i < count; i++)
            ids.Add(await db.InsertPaymentAsync(TimeSpan.Zero, to == PaymentStatus.Captured ? "authorized" : "created", Ct));
        return ids;
    }

    private static List<int> Sizes(MetricCollector<int> batches, PaymentStatus to) =>
        [.. batches.GetMeasurementSnapshot().Where(batch => Equals(batch.Tags["status"], InDatabase(to))).Select(batch => batch.Value)];

    private static string InDatabase(PaymentStatus status) => status.ToString().ToLowerInvariant();

    private Task<long> CountAsync(PaymentStatus status) =>
        ScalarAsync($"SELECT count(*) FROM payments WHERE status = '{InDatabase(status)}'");

    private async Task<long> ScalarAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private sealed class AtTheEnd(Func<Task> action) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await action();
    }

    private sealed class ClockThatBreaks : TimeProvider
    {
        public volatile bool IsBroken;

        public override long GetTimestamp() => IsBroken ? throw new InvalidOperationException("The clock is broken") : base.GetTimestamp();
    }
}
