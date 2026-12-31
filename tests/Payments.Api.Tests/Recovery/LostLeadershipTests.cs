using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Payments.Api.Acquiring;
using Payments.Api.Database;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Recovery;

/// <summary>
/// The session with the leader lock ends while the process works on. Recovery stops at once and leads again only with the
/// lock: until then nothing is sent to the bank, and two instances never share the work.
/// </summary>
[Collection("Postgres")]
public sealed class LostLeadershipTests(PostgresFixture db) : IAsyncLifetime
{
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(2);

    // Longer than the 5 s between two tries of a waiting instance.
    private static readonly TimeSpan TakeOver = TimeSpan.FromSeconds(20);

    private readonly FakeBank bank = new();
    private readonly FakeTimeProvider time = new(DateTimeOffset.UtcNow);
    private readonly PaymentStore store = new(db.DataSource);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Former_Leader_Stops_And_One_Of_Two_Instances_Goes_On()
    {
        var owed = await OwedVoidAsync();
        bank.AnswerVoid(owed, VoidOutcome.Unknown);
        await using var first = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await first.AdvanceUntilAsync(async () => await AttemptsAsync(owed) == 1);
        await using var second = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);

        await using (await RivalLeader.OustAsync(db, AdvisoryLockKeys.PaymentRecovery, Ct))
        {
            await WaitUntilLostAsync(first);
            await MakeDueAsync(owed);

            // Neither instance has the lock: however long the payment is due, nobody sends its void.
            await PassTheTimeAsync();
            Assert.Equal(1, bank.VoidsFor(owed));
        }

        // Whichever of the two asks first leads now, and it is one of them only: one void, one attempt.
        await Eventually.WaitUntilAsync(async () =>
        {
            time.Advance(RecoveryHost.Interval);
            return await AttemptsAsync(owed) == 2;
        }, TakeOver);
        await PassTheTimeAsync();
        Assert.Equal(2, bank.VoidsFor(owed));
        Assert.Equal(2, await AttemptsAsync(owed));
    }

    [Fact]
    public async Task Former_Leader_Reports_No_Ages_And_Leads_Again_Later()
    {
        var owed = await OwedVoidAsync();
        bank.AnswerVoid(owed, VoidOutcome.Unknown);
        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        using var metrics = host.ObserveBackgroundMetrics();
        await Eventually.WaitUntilAsync(() => OldestVoidOwed(host) > 0);
        await Eventually.WaitUntilAsync(() => metrics.Read("recovery") is (1, 0, > 0));
        var before = metrics.Read("recovery").LastSuccess;

        await using (await RivalLeader.OustAsync(db, AdvisoryLockKeys.PaymentRecovery, Ct))
        {
            // The new leader reports the payment: a value left behind here would keep growing after it is finished.
            await Eventually.WaitUntilAsync(() => OldestVoidOwed(host) == 0);
            await Eventually.WaitUntilAsync(() => metrics.Read("recovery") == (0, 1L, 0L));
            time.Advance(RecoveryHost.Interval);
            Assert.Equal((0, 1L, 0L), metrics.Read("recovery"));
            Assert.Equal((0, 0L, 0L), metrics.Read("outbox"));
        }

        bank.AnswerVoid(owed, VoidOutcome.Voided);
        await MakeDueAsync(owed);
        await Eventually.WaitUntilAsync(async () =>
        {
            time.Advance(RecoveryHost.Interval);
            return await db.CountPendingAsync(Ct) == 0;
        }, TakeOver);
        await Eventually.WaitUntilAsync(() => metrics.Read("recovery") is (1, 1, var last) && last > before);

        await host.StopAsync();
        Assert.Equal((0, 1L, 0L), metrics.Read("recovery"));
        Assert.Equal((0, 0L, 0L), metrics.Read("outbox"));
    }

    [Fact]
    public async Task Void_On_Its_Way_When_The_Leadership_Is_Lost_Costs_One_Attempt()
    {
        var owed = await OwedVoidAsync();

        // Two leaders for a moment: both have sent the void, and both hear nothing.
        Assert.False(await store.DeferRecoveryAsync(owed, Ct));
        Assert.False(await store.DeferRecoveryAsync(owed, Ct));
        Assert.Equal(1, await AttemptsAsync(owed));

        await MakeDueAsync(owed);
        await Task.WhenAll(store.DeferRecoveryAsync(owed, Ct), store.DeferRecoveryAsync(owed, Ct));
        Assert.Equal(2, await AttemptsAsync(owed));
    }

    private static Task WaitUntilLostAsync(RecoveryHost host) => Eventually.WaitUntilAsync(() =>
        host.Logs.GetSnapshot().Any(r => r.Message.StartsWith("Payment Recovery lost its leadership", StringComparison.Ordinal)));

    // Several intervals of recovery, with time for a pass after each.
    private async Task PassTheTimeAsync()
    {
        for (var i = 0; i < 5; i++)
        {
            time.Advance(RecoveryHost.Interval);
            await Task.Delay(TimeSpan.FromMilliseconds(100), Ct);
        }
    }

    private static double OldestVoidOwed(RecoveryHost host)
    {
        host.OldestInProgress.RecordObservableInstruments();
        return host.OldestInProgress.GetMeasurementSnapshot().Last(m => (string)m.Tags["status"]! == "void_owed").Value;
    }

    // 'voided' in the database, and the bank has not heard of it.
    private async Task<Guid> OwedVoidAsync()
    {
        var id = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        Assert.True(await store.MarkDeniedAsync(id, "42", Ct));
        return id;
    }

    private async Task<int> AttemptsAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand("SELECT recovery_attempts FROM pending_payments WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return (int)(await command.ExecuteScalarAsync(Ct))!;
    }

    private async Task MakeDueAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand("UPDATE pending_payments SET retry_after = NULL WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await command.ExecuteNonQueryAsync(Ct);
    }
}
