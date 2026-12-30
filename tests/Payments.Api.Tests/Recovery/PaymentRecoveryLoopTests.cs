using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Payments.Api.Acquiring;
using Payments.Api.Tests.Infrastructure;
using Payments.Api.Payments;
using Npgsql;

namespace Payments.Api.Tests.Recovery;

/// <summary>When recovery takes the next batch, which instance runs it, and how it stops.</summary>
[Collection("Postgres")]
public sealed class PaymentRecoveryLoopTests(PostgresFixture db) : IAsyncLifetime
{
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(1);

    // Real time in which another pass would surely have started if nothing held it back.
    // The fake clock does not move meanwhile, so a pause of Interval cannot end on its own.
    private static readonly TimeSpan QuietPeriod = TimeSpan.FromMilliseconds(300);

    private readonly FakeBank bank = new();
    private readonly FakeTimeProvider time = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Full_Batch_Is_Followed_By_The_Next_One_At_Once()
    {
        var ids = new List<Guid>();
        for (var i = 0; i < 5; i++)
        {
            var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
            bank.Answer(id, AcquirerOutcome.Approved);
            ids.Add(id);
        }

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 2, cancellationToken: Ct);

        // 2 + 2 + 1, and the clock never moves: only the last, partial batch ends with a pause.
        await host.WaitForPassesAsync(3);
        foreach (var id in ids)
            Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
    }

    [Fact]
    public async Task After_A_Partial_Batch_Recovery_Waits_Exactly_Interval()
    {
        var first = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(first, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // Stuck after the pass: recovery sees it only when the pause is over.
        var second = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(second, AcquirerOutcome.Approved);
        await Task.Delay(QuietPeriod, Ct);
        Assert.Equal(0, bank.LookupsFor(second));

        time.Advance(RecoveryHost.Interval - TimeSpan.FromSeconds(1));
        await Task.Delay(QuietPeriod, Ct);
        Assert.Equal(0, bank.LookupsFor(second));                 // a second short of the pause: still waiting

        time.Advance(TimeSpan.FromSeconds(1));
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(second, Ct) == "captured");
    }

    [Fact]
    public async Task Full_Batch_Of_Failures_Does_Not_Block_Newer_Payments()
    {
        var a = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var b = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Fail(a, b);
        var newer = await db.InsertPaymentAsync(TimeSpan.FromSeconds(40), cancellationToken: Ct);
        bank.Answer(newer, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 2, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // Both errors are deferred, so the next batch can proceed without waiting for their retry time.
        await host.WaitForPassesAsync(2);
        Assert.Equal("captured", await db.GetStatusAsync(newer, Ct));
        Assert.Equal("created", await db.GetStatusAsync(a, Ct));
        Assert.Equal("created", await db.GetStatusAsync(b, Ct));
        Assert.Equal(1, bank.LookupsFor(a));
        Assert.Equal(1, bank.LookupsFor(b));
        Assert.Equal(1, bank.LookupsFor(newer));
        await Task.Delay(QuietPeriod, Ct);
        Assert.Equal(3, bank.Lookups);
    }

    [Fact]
    public async Task Repeated_Errors_Require_Manual_Review_Without_Changing_Payment_Status()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var store = new PaymentStore(db.DataSource);

        for (var attempt = 1; attempt <= 5; attempt++)
        {
            Assert.Equal(attempt == 5, await store.DeferRecoveryAsync(id, Ct));
            Assert.Empty(await store.FindStaleInProgressAsync(RecoveryDependency.Bank, TimeSpan.FromSeconds(30), 10, Ct));
            if (attempt < 5)
            {
                await using var resetDelay = db.DataSource.CreateCommand("UPDATE pending_payments SET retry_after = now() - interval '1 second' WHERE id = $1");
                resetDelay.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
                await resetDelay.ExecuteNonQueryAsync(Ct);
                Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.Bank, TimeSpan.FromSeconds(30), 10, Ct));
            }
        }

        Assert.Equal(1, await store.CountRecoveryManualReviewAsync(Ct));
        Assert.Equal("created", await db.GetStatusAsync(id, Ct));
        await using var retry = db.DataSource.CreateCommand("UPDATE pending_payments SET recovery_attempts = 0, retry_after = NULL, manual_review = false WHERE id = $1");
        retry.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await retry.ExecuteNonQueryAsync(Ct);
        Assert.Equal(0, await store.CountRecoveryManualReviewAsync(Ct));
        Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.Bank, TimeSpan.FromSeconds(30), 10, Ct));
    }

    [Fact]
    public async Task Drill_Fails_Only_The_Selected_Payment()
    {
        var target = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var healthy = await db.InsertPaymentAsync(TimeSpan.FromSeconds(40), cancellationToken: Ct);
        bank.Answer(healthy, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 2, cancellationToken: Ct, drillPaymentId: target);
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(healthy, Ct) == "captured");
        await Eventually.WaitUntilAsync(async () =>
        {
            await using var command = db.DataSource.CreateCommand("SELECT recovery_attempts FROM pending_payments WHERE id = $1");
            command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = target });
            return (int)(await command.ExecuteScalarAsync(Ct))! == 1;
        });
        Assert.Equal(0, bank.LookupsFor(target));
        Assert.Equal("created", await db.GetStatusAsync(target, Ct));
    }

    [Fact]
    public async Task Recovery_Isolates_Repeated_Failure_And_Processes_Payment_After_Review()
    {
        var failing = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var healthy = await db.InsertPaymentAsync(TimeSpan.FromSeconds(40), cancellationToken: Ct);
        bank.Answer(failing, AcquirerOutcome.Approved);
        bank.Answer(healthy, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 2, drillPaymentId: failing, cancellationToken: Ct);
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(healthy, Ct) == "captured");

        var store = new PaymentStore(db.DataSource);
        for (var attempt = 1; attempt <= 5; attempt++)
        {
            var expected = attempt;
            await host.AdvanceUntilAsync(async () =>
            {
                await using var count = db.DataSource.CreateCommand("SELECT recovery_attempts FROM pending_payments WHERE id = $1");
                count.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = failing });
                return (int)(await count.ExecuteScalarAsync(Ct))! >= expected;
            });

            if (attempt < 5)
            {
                await using var due = db.DataSource.CreateCommand("UPDATE pending_payments SET retry_after = now() - interval '1 second' WHERE id = $1");
                due.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = failing });
                await due.ExecuteNonQueryAsync(Ct);
            }
        }

        Assert.Equal(1, await store.CountRecoveryManualReviewAsync(Ct));
        Assert.Equal("created", await db.GetStatusAsync(failing, Ct));
        Assert.Equal(0, bank.LookupsFor(failing));

        // A new process without the drill setting models disabling it in the Deployment.
        await host.DisposeAsync();
        await using var retry = db.DataSource.CreateCommand("UPDATE pending_payments SET recovery_attempts = 0, retry_after = NULL, manual_review = false WHERE id = $1");
        retry.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = failing });
        await retry.ExecuteNonQueryAsync(Ct);
        await using var normalHost = await RecoveryHost.StartAsync(db, bank, new FakeTimeProvider(), cancellationToken: Ct);
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(failing, Ct) == "captured");
        Assert.Equal(1, bank.LookupsFor(failing));
        Assert.Equal(0, await store.CountRecoveryManualReviewAsync(Ct));
    }

    [Fact]
    public async Task Only_The_Leader_Asks_The_Bank()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var otherBank = new FakeBank();
        bank.Answer(id, AcquirerOutcome.Approved);
        otherBank.Answer(id, AcquirerOutcome.Approved);

        await using var first = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await using var second = await RecoveryHost.StartAsync(db, otherBank, new FakeTimeProvider(), cancellationToken: Ct);

        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(id, Ct) == "captured");
        await Task.Delay(QuietPeriod, Ct);

        // One instance holds the advisory lock; the other waits for it and never polls.
        Assert.Equal(1, bank.Lookups + otherBank.Lookups);
        Assert.Single(new[] { first, second }, host => HasLog(host, "is the leader"));
    }

    [Fact]
    public async Task Another_Instance_Takes_Over_When_The_Leader_Stops()
    {
        var otherBank = new FakeBank();

        await using var leader = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await Eventually.WaitUntilAsync(() => HasLog(leader, "is the leader"));

        await using var follower = await RecoveryHost.StartAsync(db, otherBank, new FakeTimeProvider(), cancellationToken: Ct);
        await Task.Delay(QuietPeriod, Ct);
        Assert.False(HasLog(follower, "is the leader"));

        // The leader goes away. Its connection closes, and the lock with it, as when the process dies.
        await leader.DisposeAsync();

        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        otherBank.Answer(id, AcquirerOutcome.Approved);

        // The follower tries the lock again every 5 seconds.
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(id, Ct) == "captured", TimeSpan.FromSeconds(15));
        Assert.True(HasLog(follower, "is the leader"));
    }

    [Fact]
    public async Task Stop_During_A_Pass_Leaves_The_Payment_For_The_Next_Run()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bank.Script(id, async cancellationToken =>
        {
            asked.TrySetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);    // the bank hangs until recovery stops
            return null;
        });

        await using var stopped = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await asked.Task.WaitAsync(Eventually.DefaultTimeout, Ct);

        await stopped.DisposeAsync();                                   // would throw if the loop crashed instead of stopping

        Assert.Equal("created", await db.GetStatusAsync(id, Ct));
        Assert.DoesNotContain(stopped.Logs.GetSnapshot(), r => r.Level >= LogLevel.Error);

        // The next run, after a restart, picks the payment up.
        var nextBank = new FakeBank();
        nextBank.Answer(id, AcquirerOutcome.Approved);
        await using var next = await RecoveryHost.StartAsync(db, nextBank, new FakeTimeProvider(), cancellationToken: Ct);
        await Eventually.WaitUntilAsync(async () => await db.GetStatusAsync(id, Ct) == "captured");
    }

    private static bool HasLog(RecoveryHost host, string text) =>
        host.Logs.GetSnapshot().Any(r => r.Message.Contains(text, StringComparison.Ordinal));
}
