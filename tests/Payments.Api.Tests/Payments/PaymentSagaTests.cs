using System.Diagnostics.Metrics;
using Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// The saga of the request path on a real Postgres, with the bank and the antifraud scripted: every answer they can
/// give leads to its own status, every final status gets its event: a captured payment its PaymentCaptured, for the
/// ledger and the history, a declined or voided one its PaymentFinalized. Every outcome is also counted
/// in the metrics of the saga, with path = request.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentSagaTests(PostgresFixture db) : IAsyncLifetime
{
    // The threshold of the stand (appsettings.json): 500 roubles.
    private const long FailOpenBelowAmount = 50_000;

    private readonly FakeBank bank = new();
    private readonly ScriptedAntifraud antifraud = new();
    private readonly PaymentStore store = new(db.DataSource);
    private ServiceProvider? services;
    private MetricCollector<long> decisions = null!;
    private MetricCollector<long> failOpen = null!;
    private MetricCollector<long> voided = null!;
    private MetricCollector<long> leftInProgress = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        Assert.Empty(antifraud.Unscripted);
        if (services is not null)
        {
            decisions.Dispose();
            failOpen.Dispose();
            voided.Dispose();
            leftInProgress.Dispose();
            await services.DisposeAsync();
        }
    }

    [Fact]
    public async Task Allowed_Payment_Is_Captured_With_Fee_And_One_Event_For_The_Ledger()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        antifraud.Answer(payment.Id, AntifraudOutcome.Allow);

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Captured, result.Status);
        Assert.Equal(3000L, result.Fee);                            // 2 % of 150000, what the response shows
        Assert.Equal("captured", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));    // the event the ledger books
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));   // and the history reads
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(0, bank.VoidsFor(payment.Id));

        AssertCounted(decisions, ("outcome", "allow"), ("path", "request"));
        Assert.Empty(voided.GetMeasurementSnapshot());
        Assert.Empty(failOpen.GetMeasurementSnapshot());
    }

    [Fact]
    public async Task Denied_Payment_Is_Voided_At_The_Bank_Without_An_Event_For_The_Ledger()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        antifraud.Answer(payment.Id, AntifraudOutcome.Deny);
        bank.AnswerVoid(payment.Id, VoidOutcome.Voided);

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Voided, result.Status);
        Assert.Equal(1, bank.VoidsFor(payment.Id));                 // the compensation: the hold is released
        Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));    // no money moved: nothing for the ledger
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));   // the history has it all the same
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Null(await db.GetFeeAsync(payment.Id, Ct));

        AssertCounted(decisions, ("outcome", "deny"), ("path", "request"));
        AssertCounted(voided, ("reason", "antifraud_deny"), ("path", "request"));
    }

    [Fact]
    public async Task Void_The_Bank_Has_Nothing_For_Settles_The_Denied_Payment()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        antifraud.Answer(payment.Id, AntifraudOutcome.Deny);
        bank.AnswerVoid(payment.Id, VoidOutcome.Conflict);          // declined, and a decline is final: no hold

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Voided, result.Status);
        Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        AssertCounted(voided, ("reason", "antifraud_deny"), ("path", "request"));
    }

    [Theory]
    [InlineData(VoidOutcome.Unknown)]
    [InlineData(VoidOutcome.Unavailable)]   // the circuit is open: the void was not even sent
    [InlineData(VoidOutcome.NotFound)]      // a broken contract: no proof that nothing is held
    public async Task Denied_Payment_Is_Voided_Before_The_Bank_Hears_Of_It_And_Owes_The_Void_Until_It_Is_Confirmed(VoidOutcome answer)
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        antifraud.Answer(payment.Id, AntifraudOutcome.Deny);
        bank.ScriptVoid(payment.Id, async () =>
        {
            Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
            return answer;
        });

        var result = await Saga().RunAsync(payment, Ct);

        // Final for the client at once; the void is what recovery still has to do.
        Assert.Equal(PaymentStatus.Voided, result.Status);
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(PaymentStatus.Voided, Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, TimeSpan.Zero, 10, Ct)).Status);
        AssertCounted(voided, ("reason", "antifraud_deny"), ("path", "request"));
        Assert.Empty(leftInProgress.GetMeasurementSnapshot());
    }

    [Theory]
    [InlineData(49_999, FailOpenBelowAmount, PaymentStatus.Captured)]     // below the threshold: fail open
    [InlineData(50_000, FailOpenBelowAmount, PaymentStatus.Authorized)]   // at it: waits for a real check
    [InlineData(1_000, 0, PaymentStatus.Authorized)]                      // 0: fail open off
    public async Task Payment_Without_An_Antifraud_Decision_Is_Captured_Only_Below_The_Threshold(
        long amount, long failOpenBelowAmount, PaymentStatus expected)
    {
        var payment = await NewPaymentAsync(amount);
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        antifraud.Answer(payment.Id, AntifraudOutcome.Unknown);

        var result = await Saga(failOpenBelowAmount).RunAsync(payment, Ct);

        Assert.Equal(expected, result.Status);
        Assert.Equal(expected == PaymentStatus.Captured ? 1L : 0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(expected == PaymentStatus.Captured ? 0L : 1L, await db.CountPendingAsync(Ct));
        Assert.Equal(0, bank.VoidsFor(payment.Id));                 // no decision is not a deny

        AssertCounted(decisions, ("outcome", "unknown"), ("path", "request"));
        if (expected == PaymentStatus.Captured)
        {
            Assert.Single(failOpen.GetMeasurementSnapshot());       // the risk taken on
            Assert.Empty(leftInProgress.GetMeasurementSnapshot());
        }
        else
        {
            Assert.Empty(failOpen.GetMeasurementSnapshot());
            AssertCounted(leftInProgress, ("waits_for", "antifraud"), ("path", "request"));
        }
    }

    [Fact]
    public async Task Payment_Declined_By_The_Bank_Is_Not_Checked()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Declined);

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Declined, result.Status);
        Assert.Equal("declined", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0, antifraud.ChecksFor(payment.Id));           // nothing is held, nothing to check
    }

    [Fact]
    public async Task Payment_Without_An_Answer_From_The_Bank_Stays_Created_And_Unchecked()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Unknown);

        var result = await Saga().RunAsync(payment, Ct);

        // The bank may have approved: recovery asks it later and goes on from its answer.
        Assert.Equal(PaymentStatus.Created, result.Status);
        Assert.Equal("created", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(1L, await db.CountPendingAsync(Ct));
        Assert.Equal(0, antifraud.ChecksFor(payment.Id));
        AssertCounted(leftInProgress, ("waits_for", "bank"), ("path", "request"));
        Assert.Empty(decisions.GetMeasurementSnapshot());
    }

    [Fact]
    public async Task Payment_The_Bank_Reports_As_Voided_Is_Recorded_As_Voided()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Voided);

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Voided, result.Status);
        Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(0, antifraud.ChecksFor(payment.Id));
        AssertCounted(voided, ("reason", "bank_voided"), ("path", "request"));
    }

    [Fact]
    public async Task Payment_Settled_Elsewhere_During_The_Check_Is_Answered_As_Recorded()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);

        // Recovery took the payment for stuck and captured it while the antifraud was still answering this saga.
        antifraud.Script(payment.Id, async () =>
        {
            await db.SetStatusAsync(payment.Id, "captured", Ct);
            return new AntifraudDecision(AntifraudOutcome.Allow);
        });

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Captured, result.Status);        // what the database holds
        Assert.Equal(0L, await db.CountOutboxAsync(Ct));            // the saga wrote no second event
    }

    [Fact]
    public async Task Payment_Whose_Authorized_Is_Lost_During_The_Check_Is_Captured_By_Recovery_With_One_Event()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        bank.Answer(payment.Id, AcquirerOutcome.Approved);
        LoseAuthorizedDuringTheCheck(payment.Id, AntifraudOutcome.Allow);
        var saga = Saga();

        var answered = await saga.RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Created, answered.Status);       // 202: a capture goes only from 'authorized'
        Assert.Equal(0L, await db.CountOutboxAsync(Ct));
        Assert.Equal(1L, await db.CountPendingAsync(Ct));

        antifraud.Answer(payment.Id, AntifraudOutcome.Allow);
        var recovered = await saga.ContinueAsync(answered, Ct);

        Assert.Equal(PaymentStatus.Captured, recovered.Payment.Status);
        Assert.Equal(1, bank.LookupsFor(payment.Id));               // asked for its decision, not authorized again
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Payment_Whose_Authorized_Is_Lost_During_The_Check_Is_Voided_If_Denied()
    {
        var payment = await NewPaymentAsync();
        bank.AnswerAuthorization(payment.Id, AcquirerOutcome.Approved);
        bank.AnswerVoid(payment.Id, VoidOutcome.Voided);
        LoseAuthorizedDuringTheCheck(payment.Id, AntifraudOutcome.Deny);

        var result = await Saga().RunAsync(payment, Ct);

        Assert.Equal(PaymentStatus.Voided, result.Status);
        Assert.Equal("voided", await db.GetStatusAsync(payment.Id, Ct));
        Assert.Equal(1, bank.VoidsFor(payment.Id));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    // Postgres crashes and takes back an 'authorized' that did not wait for the disk (PaymentStoreOptions), and the request
    // outlives it. AuthorizedCommitTests do it with a real crash.
    private void LoseAuthorizedDuringTheCheck(Guid paymentId, AntifraudOutcome outcome) => antifraud.Script(paymentId, async () =>
    {
        Assert.Equal("authorized", await db.GetStatusAsync(paymentId, Ct));
        await db.SetStatusAsync(paymentId, "created", Ct);
        return ScriptedAntifraud.Decision(outcome);
    });

    // The saga as Program.cs registers it, with the bank and the antifraud scripted.
    private PaymentSaga Saga(long failOpenBelowAmount = FailOpenBelowAmount)
    {
        var collection = new ServiceCollection()
            .AddMetrics()
            .AddFakeLogging()
            .AddSingleton(db.DataSource)
            .AddSingleton(TimeProvider.System)
            .AddSingleton<IAcquirer>(bank)
            .AddSingleton<IAntifraud>(antifraud)
            .AddSingleton<PaymentStore>()
            .AddSingleton<MerchantQuotas>()
            .AddSingleton<PaymentCompletion>()
            .AddSingleton<PaymentsMetrics>()
            .AddPaymentTransitions()
            .AddTransient<PaymentSaga>();

        collection.AddOptions<FeeOptions>();
        collection.AddOptions<MerchantRateLimitOptions>();
        collection.Configure<AntifraudOptions>(options => options.FailOpenBelowAmount = failOpenBelowAmount);

        services = collection.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });

        var meterFactory = services.GetRequiredService<IMeterFactory>();
        decisions = new MetricCollector<long>(meterFactory, PaymentsMetrics.MeterName, "payments.antifraud.decisions");
        failOpen = new MetricCollector<long>(meterFactory, PaymentsMetrics.MeterName, "payments.antifraud.fail_open");
        voided = new MetricCollector<long>(meterFactory, PaymentsMetrics.MeterName, "payments.voided");
        leftInProgress = new MetricCollector<long>(meterFactory, PaymentsMetrics.MeterName, "payments.left_in_progress");

        return services.GetRequiredService<PaymentSaga>();
    }

    // One measurement of 1, with exactly these tags.
    private static void AssertCounted(MetricCollector<long> collector, params (string Name, string Value)[] tags)
    {
        var measurement = Assert.Single(collector.GetMeasurementSnapshot());
        Assert.Equal(1, measurement.Value);
        Assert.Equal(
            tags.ToDictionary(t => t.Name, t => (object?)t.Value),
            measurement.Tags.ToDictionary(t => t.Key, t => t.Value));
    }

    private IReadOnlyList<FakeLogRecord> Logs() => services!.GetFakeLogCollector().GetSnapshot();

    // Written as the endpoint writes it, before the saga starts.
    private async Task<Payment> NewPaymentAsync(long amount = 150_000)
    {
        var payment = new Payment(
            Id: Guid.CreateVersion7(),
            MerchantId: 42,
            IdempotencyKey: Guid.NewGuid().ToString(),
            RequestHash: "test",
            Amount: amount,
            Currency: "RUB",
            Fee: null,
            Status: PaymentStatus.Created,
            CreatedAt: DateTimeOffset.UtcNow);

        Assert.NotNull(await store.TryInsertAsync(payment, Ct));
        return payment;
    }
}
