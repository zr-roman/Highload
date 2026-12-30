using Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Recovery;

/// <summary>
/// A stuck payment the bank has no decision for (stage 7): first 'voided' in the database, with the debt of a void in the
/// same statement, then the void at the bank. What the tests hold on to: the request and recovery never take decisions
/// about one payment that do not fit together, whatever moment they meet at. A captured payment keeps its money, any other
/// one holds none.
/// </summary>
[Collection("Postgres")]
public sealed class TimeoutReversalTests(PostgresFixture db) : IAsyncLifetime
{
    // Older than RecoveryHost.StaleAfter: recovery takes such a payment on its first pass.
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(1);

    private readonly FakeBank bank = new();
    private readonly FakeTimeProvider time = new();
    private readonly PaymentStore store = new(db.DataSource);
    private readonly List<ServiceProvider> providers = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        foreach (var provider in providers)
            await provider.DisposeAsync();
    }

    [Theory]
    [InlineData(VoidOutcome.Voided)]
    [InlineData(VoidOutcome.Conflict)]      // the bank declined the late authorization, for good: no hold either
    public async Task Payment_The_Bank_Knows_Nothing_Of_Is_Voided_Here_And_At_The_Bank(VoidOutcome answer)
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.NoDecision(id);
        bank.ScriptVoid(id, async () =>
        {
            // The decision comes first: by the time the bank hears of it, the request can authorize the payment no more.
            Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
            Assert.True(await OwesVoidAsync(id));
            return answer;
        });

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1, bank.VoidsFor(id));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));       // the debt is paid
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));

        var voided = Assert.Single(host.Voided.GetMeasurementSnapshot());
        Assert.Equal("timeout_reversal", voided.Tags["reason"]);
        Assert.Equal("recovery", voided.Tags["path"]);
        Assert.Empty(host.Declined.GetMeasurementSnapshot());
        Assert.Equal(1, Assert.Single(host.Passes).GetTagItem("recovery.voided"));
    }

    [Theory]
    [InlineData(VoidOutcome.Unknown)]
    [InlineData(VoidOutcome.NotFound)]      // a bank that has not recorded the void would approve a late authorization
    public async Task Void_The_Bank_Has_Not_Confirmed_Is_Sent_Again_Until_A_Person_Has_To_Look(VoidOutcome answer)
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.NoDecision(id);
        bank.AnswerVoid(id, answer);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);

        for (var attempt = 1; attempt <= 5; attempt++)
        {
            var expected = attempt;
            await host.AdvanceUntilAsync(async () => await AttemptsAsync(id) == expected);

            Assert.Equal(attempt, bank.VoidsFor(id));       // not before its pause is over, and one per pass
            Assert.True(await OwesVoidAsync(id));
            Assert.Equal(attempt == 5 ? 1L : 0L, await store.CountRecoveryManualReviewAsync(Ct));
            await MakeDueAsync(id);
        }

        // For the merchant the payment has been final since the first pass, and the bank was asked for a decision once.
        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
        Assert.Equal(1, bank.LookupsFor(id));
        Assert.Single(host.Voided.GetMeasurementSnapshot());
    }

    [Fact]
    public async Task Unconfirmed_Void_Does_Not_Hold_Back_The_Rest_Of_The_Pass()
    {
        var owed = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);     // the oldest: first
        var approved = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.NoDecision(owed);
        bank.AnswerVoid(owed, VoidOutcome.Unknown);
        bank.Answer(approved, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(approved, Ct));
        Assert.True(await OwesVoidAsync(owed));
    }

    [Fact]
    public async Task Void_Is_Sent_After_A_Crash_Between_The_Transition_And_The_Bank()
    {
        // The process died right after the statement: 'voided' in the database, the bank has heard nothing.
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        Assert.True(await store.MarkReversedAsync(id, "42", Ct));
        bank.AnswerVoid(id, VoidOutcome.Voided);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal(1, bank.VoidsFor(id));
        Assert.Equal(0, bank.LookupsFor(id));
        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));        // the event of the transition, not a second one
    }

    [Fact]
    public async Task Failed_Transition_Leaves_Neither_The_Status_Nor_The_Event_Nor_The_Debt()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        await ExecuteAsync("ALTER TABLE outbox ADD CONSTRAINT refuse_finalized CHECK (topic <> 'payments.finalized')");
        try
        {
            await Assert.ThrowsAsync<PostgresException>(() => store.MarkReversedAsync(id, "42", Ct));
        }
        finally
        {
            await ExecuteAsync("ALTER TABLE outbox DROP CONSTRAINT refuse_finalized");
        }

        Assert.Equal("created", await db.GetStatusAsync(id, Ct));
        Assert.False(await OwesVoidAsync(id));
        Assert.Equal(1L, await db.CountPendingAsync(Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Ct));
    }

    [Fact]
    public async Task Request_That_Authorizes_After_The_Lookup_Wins_And_No_Void_Is_Sent()
    {
        var payment = await StuckPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        bank.Script(payment.Id, async _ =>
        {
            // 404 is on its way to recovery, and the request wakes up and takes the payment to the end meanwhile.
            Assert.Equal(PaymentStatus.Captured, (await Saga(bank).RunAsync(payment, Ct)).Status);
            return null;
        });

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0, bank.VoidsFor(payment.Id));             // a captured payment never loses its money
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
        Assert.Equal(1, Assert.Single(host.Passes).GetTagItem("recovery.previously_resolved"));
    }

    [Fact]
    public async Task Authorization_Later_Than_The_Reversal_Leaves_No_Hold()
    {
        var payment = await StuckPaymentAsync();
        var remembering = new RememberingBank();
        Assert.Equal(SagaStep.Done, (await Saga(remembering).ContinueAsync(payment, Ct)).Step);

        var answer = await Saga(remembering).RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Voided, answer.Status);      // the client hears what the database says
        Assert.False(remembering.Holds(payment.Id));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
    }

    [Fact]
    public async Task Authorization_Between_The_Transition_And_The_Void_Loses_Its_Hold()
    {
        var payment = await StuckPaymentAsync();
        var remembering = new RememberingBank();
        Assert.True(await store.MarkReversedAsync(payment.Id, "42", Ct));

        var answer = await Saga(remembering).RunAsync(payment, Ct);
        Assert.Equal(PaymentStatus.Voided, answer.Status);
        Assert.True(remembering.Holds(payment.Id));             // approved, but 'authorized' could not be written...

        var owed = Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, RecoveryHost.StaleAfter, 10, Ct));
        await Saga(remembering).ContinueAsync(owed, Ct);
        Assert.False(remembering.Holds(payment.Id));            // ...and the void owed since the reversal releases it
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Late_Authorization_The_Bank_Declines_Pays_The_Debt_And_The_Payment_Stays_Voided()
    {
        var payment = await StuckPaymentAsync();
        Assert.True(await store.MarkReversedAsync(payment.Id, "42", Ct));
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Declined);
        bank.AnswerVoid(payment.Id, VoidOutcome.Conflict);

        Assert.Equal(PaymentStatus.Voided, (await Saga(bank).RunAsync(payment, Ct)).Status);
        var owed = Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, RecoveryHost.StaleAfter, 10, Ct));
        Assert.Equal(SagaStep.Done, (await Saga(bank).ContinueAsync(owed, Ct)).Step);

        Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));        // one final event, not a decline after a void
    }

    [Fact]
    public async Task Request_And_Recovery_At_Once_Never_Leave_A_Hold_Without_A_Capture_Or_A_Capture_Without_A_Hold()
    {
        const int payments = 200;
        var remembering = new RememberingBank(() => Task.Delay(Random.Shared.Next(4), Ct));
        var request = Saga(remembering);
        var recovery = Saga(remembering);
        var stuck = new List<Payment>();
        while (stuck.Count < payments)
            stuck.Add(await StuckPaymentAsync());

        await Parallel.ForEachAsync(stuck, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = Ct }, async (payment, ct) =>
        {
            var late = Task.Run(async () =>
            {
                await Task.Delay(Random.Shared.Next(4), ct);
                return await request.RunAsync(payment, ct);
            }, ct);
            await Task.WhenAll(late, recovery.ContinueAsync(payment, ct));
        });

        var captured = 0;
        foreach (var payment in stuck)
        {
            var status = await db.GetStatusAsync(payment.Id, Ct);
            Assert.True(status is "captured" or "voided", status);
            Assert.Equal(status == "captured", remembering.Holds(payment.Id));
            captured += status == "captured" ? 1 : 0;
        }

        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(payments, await db.CountOutboxAsync(Ct));      // one final event each
        Assert.InRange(captured, 1, payments - 1);                  // both sides won some: the race did take place
    }

    // The saga as the request and recovery get it, each its own, with a bank of the test and an antifraud that allows.
    private PaymentSaga Saga(IAcquirer acquirer)
    {
        var services = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton(db.DataSource)
            .AddSingleton(TimeProvider.System)
            .AddSingleton(acquirer)
            .AddSingleton<IAntifraud>(new ScriptedAntifraud(otherwise: AntifraudOutcome.Allow))
            .AddSingleton<PaymentStore>()
            .AddSingleton<MerchantQuotas>()
            .AddSingleton<PaymentCompletion>()
            .AddSingleton<PaymentsMetrics>()
            .AddPaymentTransitions()
            .AddTransient<PaymentSaga>();
        services.AddOptions<FeeOptions>();
        services.AddOptions<MerchantRateLimitOptions>();
        services.AddOptions<AntifraudOptions>();

        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        providers.Add(provider);
        return provider.GetRequiredService<PaymentSaga>();
    }

    private async Task<Payment> StuckPaymentAsync() =>
        (await store.FindByIdAsync(await db.InsertPaymentAsync(Stale, cancellationToken: Ct), Ct))!;

    private Task<bool> OwesVoidAsync(Guid id) => ReadQueueAsync(id, "bank_void_owed", false);

    private Task<int> AttemptsAsync(Guid id) => ReadQueueAsync(id, "recovery_attempts", 0);

    private async Task<T> ReadQueueAsync<T>(Guid id, string column, T missing)
    {
        await using var command = db.DataSource.CreateCommand($"SELECT {column} FROM pending_payments WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await command.ExecuteScalarAsync(Ct) is T value ? value : missing;
    }

    // The pause is counted by the clock of the database, which a test cannot move.
    private async Task MakeDueAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand("UPDATE pending_payments SET retry_after = now() WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await command.ExecuteNonQueryAsync(Ct);
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Ct);
    }
}
