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
/// A payment the antifraud denied, when something goes wrong around its void. The antifraud keeps its decision in Redis and
/// may lose it, so in every test here it would allow the payment if asked again. A payment whose void was sent is never
/// captured: the ledger would book money the bank no longer holds.
/// </summary>
[Collection("Postgres")]
public sealed class DeniedPaymentTests(PostgresFixture db) : IAsyncLifetime
{
    // Older than RecoveryHost.StaleAfter: recovery takes such a payment on its first pass.
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(1);

    private readonly FakeBank bank = new();
    private readonly ScriptedAntifraud antifraud = new();
    private readonly FakeTimeProvider time = new();
    private readonly PaymentStore store = new(db.DataSource);
    private readonly List<ServiceProvider> providers = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        Assert.Empty(antifraud.Unscripted);
        foreach (var provider in providers)
            await provider.DisposeAsync();
    }

    [Fact]
    public async Task Lost_Answer_To_The_Void_And_A_Lost_Deny_Do_Not_Capture_The_Payment()
    {
        var payment = await StuckPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        bank.AnswerVoid(payment.Id, VoidOutcome.Unknown);           // the bank voided it, the answer was lost
        antifraud.AnswerInTurn(payment.Id, AntifraudOutcome.Deny, AntifraudOutcome.Allow);

        Assert.Equal(PaymentStatus.Voided, (await Saga().RunAsync(payment, Ct)).Status);
        bank.AnswerVoid(payment.Id, VoidOutcome.Voided);
        await using var host = await RecoverAsync();

        await AssertVoidedAsync(payment.Id, voids: 2);
        Assert.Equal(1, antifraud.ChecksFor(payment.Id));           // the decision is in the row, nobody asks again
    }

    [Theory]
    [InlineData(false)]     // before the void was sent
    [InlineData(true)]      // after the bank voided, before the debt was settled
    public async Task Crash_Around_The_Void_Does_Not_Capture_The_Payment(bool bankHasVoided)
    {
        var payment = await StuckPaymentAsync("authorized");
        var remembering = new RememberingBank();
        await remembering.AuthorizeAsync(payment, Ct);
        antifraud.Answer(payment.Id, AntifraudOutcome.Allow);
        Assert.True(await store.MarkDeniedAsync(payment.Id, "42", Ct));
        if (bankHasVoided)
            await remembering.VoidAsync(payment, Ct);

        var owed = Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, RecoveryHost.StaleAfter, 10, Ct));
        Assert.Equal(SagaStep.Done, (await Saga(remembering).ContinueAsync(owed, Ct)).Step);

        Assert.False(remembering.Holds(payment.Id));
        await AssertVoidedAsync(payment.Id, voids: 0);              // FakeBank took no part
    }

    [Fact]
    public async Task Request_That_Fails_Open_While_Recovery_Voids_Does_Not_Capture_The_Payment()
    {
        var payment = await StuckPaymentAsync();
        var saga = Saga();
        var voidSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var requestDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<SagaResult>? recovery = null;
        var checks = 0;
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        bank.ScriptVoid(payment.Id, async () =>
        {
            voidSent.SetResult();
            await requestDone.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            return VoidOutcome.Voided;
        });

        // The check of the request times out. Recovery has taken the payment for stuck meanwhile, got a deny, and its void
        // is at the bank when the request fails open.
        antifraud.Script(payment.Id, async () =>
        {
            if (Interlocked.Increment(ref checks) > 1)
                return ScriptedAntifraud.Decision(AntifraudOutcome.Deny);

            recovery = saga.ContinueAsync(payment with { Status = PaymentStatus.Authorized }, Ct);
            await voidSent.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            return ScriptedAntifraud.Decision(AntifraudOutcome.Unknown);
        });

        var answer = await saga.RunAsync(payment, Ct);
        requestDone.SetResult();

        Assert.Equal(PaymentStatus.Voided, answer.Status);          // the client hears what the database says
        Assert.Equal(SagaStep.Done, (await recovery!).Step);
        await AssertVoidedAsync(payment.Id, voids: 1);
    }

    [Fact]
    public async Task Unconfirmed_Void_Is_Deferred_And_Does_Not_Hold_Back_The_Rest_Of_The_Pass()
    {
        var denied = await StuckPaymentAsync("authorized", TimeSpan.FromMinutes(2));    // the oldest: first
        var other = await StuckPaymentAsync("authorized");
        antifraud.Answer(denied.Id, AntifraudOutcome.Deny);
        antifraud.Answer(other.Id, AntifraudOutcome.Allow);
        bank.AnswerVoid(denied.Id, VoidOutcome.Unknown);

        await using var host = await RecoverAsync();

        Assert.Equal("captured", await db.GetStatusAsync(other.Id, Ct));
        Assert.Equal("voided", await db.GetStatusAsync(denied.Id, Ct));
        await using var command = db.DataSource.CreateCommand(
            "SELECT recovery_attempts FROM pending_payments WHERE id = $1 AND bank_void_owed AND retry_after > now()");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = denied.Id });
        Assert.Equal(1, await command.ExecuteScalarAsync(Ct));
    }

    private async Task AssertVoidedAsync(Guid id, int voids)
    {
        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(voids, bank.VoidsFor(id));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));   // nothing for the ledger
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
    }

    private async Task<RecoveryHost> RecoverAsync()
    {
        var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);
        return host;
    }

    private async Task<Payment> StuckPaymentAsync(string status = "created", TimeSpan? age = null) =>
        (await store.FindByIdAsync(await db.InsertPaymentAsync(age ?? Stale, status, Ct), Ct))!;

    private PaymentSaga Saga(IAcquirer? acquirer = null)
    {
        var services = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton(db.DataSource)
            .AddSingleton(TimeProvider.System)
            .AddSingleton(acquirer ?? bank)
            .AddSingleton<IAntifraud>(antifraud)
            .AddSingleton<PaymentStore>()
            .AddSingleton<MerchantQuotas>()
            .AddSingleton<PaymentCompletion>()
            .AddSingleton<PaymentsMetrics>()
            .AddPaymentTransitions()
            .AddTransient<PaymentSaga>();
        services.AddOptions<FeeOptions>();
        services.AddOptions<MerchantRateLimitOptions>();
        services.Configure<AntifraudOptions>(options => options.FailOpenBelowAmount = RecoveryHost.FailOpenBelowAmount);

        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        providers.Add(provider);
        return provider.GetRequiredService<PaymentSaga>();
    }
}
