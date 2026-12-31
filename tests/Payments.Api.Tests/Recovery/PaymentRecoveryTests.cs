using System.Diagnostics;
using System.Net;
using Contracts;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Recovery;

/// <summary>
/// What recovery does with each stuck payment: the answers of the bank and the antifraud, races and failures, which
/// payments it takes. Recovery runs the same saga as the request, from where it stopped, and never fails open.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentRecoveryTests(PostgresFixture db) : IAsyncLifetime
{
    // Older than RecoveryHost.StaleAfter: recovery takes such a payment on its first pass.
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(1);

    private readonly FakeBank bank = new();
    private readonly ScriptedAntifraud antifraud = new();
    private readonly FakeTimeProvider time = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync()
    {
        Assert.Empty(bank.Unscripted);
        Assert.Empty(antifraud.Unscripted);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Approved_And_Allowed_Payment_Is_Captured_With_Fee_And_One_Event_For_The_Ledger()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(id, AcquirerOutcome.Approved);
        antifraud.Answer(id, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(3000L, await db.GetFeeAsync(id, Ct));          // 2 % of 150000 by default FeeOptions
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));    // the event Ledger books
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));   // and the history reads, as in the request
        Assert.Equal(0L, await db.CountPendingAsync(Ct));           // out of the queue of recovery, in the same statement
        Assert.Single(host.Captured.GetMeasurementSnapshot());      // the same metric the endpoint feeds

        var record = Assert.Single(host.Logs.GetSnapshot(), r => r.GetStructuredStateValue("Reason") is not null);
        Assert.Equal("Captured", record.GetStructuredStateValue("Status"));
        Assert.Equal("the antifraud allowed it", record.GetStructuredStateValue("Reason"));
    }

    [Fact]
    public async Task Payment_Declined_At_The_Bank_Is_Declined()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(id, AcquirerOutcome.Declined);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("declined", await db.GetStatusAsync(id, Ct));
        Assert.Null(await db.GetFeeAsync(id, Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));    // nothing for Ledger to book
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Single(host.Declined.GetMeasurementSnapshot());

        var record = Assert.Single(host.Logs.GetSnapshot(), r => r.GetStructuredStateValue("Reason") is not null);
        Assert.Equal("Declined", record.GetStructuredStateValue("Status"));
        Assert.Equal("the bank declined it", record.GetStructuredStateValue("Reason"));
        Assert.Equal(0, antifraud.ChecksFor(id));                  // nothing is held, nothing to check
    }

    [Fact]
    public async Task Payment_Voided_At_The_Bank_Is_Recorded_As_Voided_And_The_Batch_Goes_On()
    {
        var voided = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var approved = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(voided, AcquirerOutcome.Voided);
        bank.Answer(approved, AcquirerOutcome.Approved);
        antifraud.Answer(approved, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // No money is held: neither captured nor declined, which would hide that the bank had approved it.
        Assert.Equal("voided", await db.GetStatusAsync(voided, Ct));
        Assert.Null(await db.GetFeeAsync(voided, Ct));
        Assert.Equal(0, antifraud.ChecksFor(voided));

        // The bank answered, so it is not taken for down: the rest of the batch is recovered in the same pass.
        Assert.Equal("captured", await db.GetStatusAsync(approved, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        var pass = Assert.Single(host.Passes);
        Assert.Equal(1, Tag(pass, "recovery.captured"));
        Assert.Equal(1, Tag(pass, "recovery.voided"));
        Assert.Equal(0, Tag(pass, "recovery.skipped"));
    }

    [Fact]
    public async Task Each_Payment_Of_A_Batch_Gets_Its_Own_Outcome()
    {
        var approved = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var declined = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        var missing = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(approved, AcquirerOutcome.Approved);
        bank.Answer(declined, AcquirerOutcome.Declined);
        bank.NoDecision(missing);               // 404: reversed, see TimeoutReversalTests
        bank.AnswerVoid(missing, VoidOutcome.Voided);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(approved, Ct));
        Assert.Equal("declined", await db.GetStatusAsync(declined, Ct));
        Assert.Equal("voided", await db.GetStatusAsync(missing, Ct));

        var pass = Assert.Single(host.Passes);
        Assert.Equal(ActivityStatusCode.Unset, pass.Status);
        Assert.Equal(3, Tag(pass, "recovery.batch.size"));
        Assert.Equal(1, Tag(pass, "recovery.captured"));
        Assert.Equal(1, Tag(pass, "recovery.declined"));
        Assert.Equal(1, Tag(pass, "recovery.voided"));
        Assert.Equal(0, Tag(pass, "recovery.skipped"));
        Assert.Equal(0, Tag(pass, "recovery.previously_resolved"));
    }

    [Fact]
    public async Task Payment_Finished_By_The_Endpoint_During_The_Lookup_Is_Not_Written_Twice()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Script(id, async cancellationToken =>
        {
            // The endpoint gets the bank's late answer and captures the payment while recovery is still asking.
            // This stand-in for the endpoint writes no outbox event, so any event would be recovery's.
            await db.SetStatusAsync(id, "captured", cancellationToken);
            return new AcquirerDecision(AcquirerOutcome.Approved);
        });

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Ct));            // WHERE status = 'created' found nothing to authorize
        Assert.Empty(host.Captured.GetMeasurementSnapshot());       // and the payment was not counted twice
        Assert.Equal(1, Tag(Assert.Single(host.Passes), "recovery.previously_resolved"));
    }

    [Fact]
    public async Task Failing_Payment_Stays_Created_And_Does_Not_Stop_The_Rest()
    {
        var failing = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), cancellationToken: Ct);   // the oldest: asked first
        var approved = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        var declined = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Fail(failing);
        bank.Answer(approved, AcquirerOutcome.Approved);
        bank.Answer(declined, AcquirerOutcome.Declined);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("created", await db.GetStatusAsync(failing, Ct));    // the next pass retries it
        Assert.Equal("captured", await db.GetStatusAsync(approved, Ct));
        Assert.Equal("declined", await db.GetStatusAsync(declined, Ct));
        Assert.Equal(1, Tag(Assert.Single(host.Passes), "recovery.skipped"));

        var error = Assert.Single(host.Logs.GetSnapshot(), r => r.Level == LogLevel.Error);
        Assert.Equal(failing.ToString(), error.GetStructuredStateValue("PaymentId"));
        Assert.IsType<InvalidOperationException>(error.Exception);
    }

    [Theory]
    [InlineData("created", "Bank")]
    [InlineData("authorized", "Antifraud")]
    public async Task Open_Circuit_Preserves_Last_Success_Until_Recovery_Resumes(string status, string dependency)
    {
        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        // All three queues have completed an empty pass at the same instant.
        await Eventually.WaitUntilAsync(() => host.LastSuccessfulPass > 0);
        var before = host.LastSuccessfulPass;

        var id = await db.InsertPaymentAsync(Stale, status, Ct);
        if (status == "created")
            bank.Script(id, _ => Task.FromResult<AcquirerDecision?>(AcquirerDecision.Unavailable));
        antifraud.Script(id, () => Task.FromResult(AntifraudDecision.Unavailable));

        await host.AdvanceUntilAsync(() => Task.FromResult(host.Logs.GetSnapshot().Count(
            r => r.Message.StartsWith($"{dependency} unavailable", StringComparison.Ordinal)) >= 2));
        Assert.Equal(before, host.LastSuccessfulPass);

        antifraud.Answer(id, AntifraudOutcome.Allow);
        if (status == "created")
            bank.Answer(id, AcquirerOutcome.Approved);
        await host.AdvanceUntilAsync(async () => host.LastSuccessfulPass > before && await db.GetStatusAsync(id, Ct) == "captured");
    }

    [Fact]
    public async Task Open_Circuit_Of_The_Bank_Stops_The_Pass_And_Recovery_Retries_After_Interval()
    {
        var first = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        var second = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.DownThenAnswer(first, AcquirerOutcome.Approved);
        bank.Answer(second, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // The circuit is open, so the bank is down: the rest of the pass is skipped without asking it again.
        Assert.Equal(0, bank.LookupsFor(second));
        Assert.Equal("created", await db.GetStatusAsync(first, Ct));
        Assert.Equal("created", await db.GetStatusAsync(second, Ct));

        var pass = Assert.Single(host.Passes);
        Assert.Equal(ActivityStatusCode.Error, pass.Status);
        Assert.Equal(2, Tag(pass, "recovery.skipped"));

        await host.AdvanceUntilAsync(async () => await db.GetStatusAsync(second, Ct) == "captured");

        Assert.Equal("captured", await db.GetStatusAsync(first, Ct));
        Assert.Contains(host.Logs.GetSnapshot(), r => r.Level == LogLevel.Warning && r.Message.StartsWith("Bank unavailable", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Lookups_Without_An_Answer_At_The_Head_Of_The_Queue_Do_Not_Hold_Back_The_Rest()
    {
        const int Workers = 8;      // as in RecoveryOptions: a silent payment for every worker
        var silent = new List<Guid>();
        for (var i = 0; i < Workers; i++)
        {
            var id = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), cancellationToken: Ct);
            bank.Answer(id, AcquirerOutcome.Unknown);
            silent.Add(id);
        }
        var answered = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(answered, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, parallelism: Workers, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(answered, Ct));
        foreach (var id in silent)
            Assert.Equal("created", await db.GetStatusAsync(id, Ct));

        var pass = Assert.Single(host.Passes);
        Assert.NotEqual(ActivityStatusCode.Error, pass.Status);
        Assert.Equal(Workers, Tag(pass, "recovery.skipped"));
        Assert.DoesNotContain(host.Logs.GetSnapshot(), r => r.Message.StartsWith("Bank unavailable", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(40, 30)]        // half the age, but not below 30 seconds
    [InlineData(240, 120)]
    [InlineData(3600, 300)]     // and not above 5 minutes
    public async Task Lookup_Without_An_Answer_Is_Postponed_By_Half_The_Age_And_Is_Not_An_Attempt(int ageSeconds, int pauseSeconds)
    {
        var id = await db.InsertPaymentAsync(TimeSpan.FromSeconds(ageSeconds), cancellationToken: Ct);
        bank.Answer(id, AcquirerOutcome.Unknown);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        await AssertPostponedAsync(id, pauseSeconds);
    }

    private async Task AssertPostponedAsync(Guid id, int pauseSeconds)
    {
        await using var command = db.DataSource.CreateCommand("""
            SELECT recovery_attempts, manual_review, extract(epoch FROM retry_after - now())::float8 FROM pending_payments WHERE id = $1
            """);
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await using var row = await command.ExecuteReaderAsync(Ct);
        Assert.True(await row.ReadAsync(Ct));
        Assert.Equal(0, row.GetInt32(0));
        Assert.False(row.GetBoolean(1));
        Assert.InRange(row.GetDouble(2), pauseSeconds - 20, pauseSeconds + 10);    // the machine may be slow, the clock is real
    }

    [Fact]
    public async Task Fresh_And_Finished_Payments_Are_Left_Alone()
    {
        var fresh = await db.InsertPaymentAsync(TimeSpan.FromSeconds(1), cancellationToken: Ct);   // the endpoint may still be waiting for the bank
        var captured = await db.InsertPaymentAsync(Stale, "captured", Ct);
        var declined = await db.InsertPaymentAsync(Stale, "declined", Ct);
        var stuck = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(stuck, AcquirerOutcome.Approved);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal(stuck, Assert.Single(bank.LookupOrder));              // the bank was asked about this one only
        Assert.Equal("captured", await db.GetStatusAsync(stuck, Ct));
        Assert.Equal("created", await db.GetStatusAsync(fresh, Ct));
        Assert.Equal("captured", await db.GetStatusAsync(captured, Ct));
        Assert.Equal("declined", await db.GetStatusAsync(declined, Ct));
    }

    [Fact]
    public async Task Authorized_Payment_Goes_On_From_The_Antifraud_Without_Asking_The_Bank()
    {
        var authorized = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        antifraud.Answer(authorized, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // The approval is in the status already: the bank is not asked again.
        Assert.Equal(0, bank.LookupsFor(authorized));
        Assert.Equal(1, antifraud.ChecksFor(authorized));
        Assert.Equal("captured", await db.GetStatusAsync(authorized, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Authorized_Payment_Denied_By_The_Antifraud_Is_Voided_At_The_Bank()
    {
        var authorized = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        antifraud.Answer(authorized, AntifraudOutcome.Deny);
        bank.AnswerVoid(authorized, VoidOutcome.Voided);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal(1, bank.VoidsFor(authorized));
        Assert.Equal("voided", await db.GetStatusAsync(authorized, Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1, Tag(Assert.Single(host.Passes), "recovery.voided"));

        // The same metrics as in the request, told apart by the path.
        Assert.Equal(("deny", "recovery"), OutcomeAndPath(Assert.Single(host.AntifraudDecisions.GetMeasurementSnapshot())));
        var voidedMeasurement = Assert.Single(host.Voided.GetMeasurementSnapshot());
        Assert.Equal("antifraud_deny", voidedMeasurement.Tags["reason"]);
        Assert.Equal("recovery", voidedMeasurement.Tags["path"]);
    }

    [Fact]
    public async Task Approved_Payment_Without_An_Antifraud_Decision_Waits_In_Authorized_And_Is_Never_Captured_Unchecked()
    {
        // Both well below RecoveryHost.FailOpenBelowAmount: the request path would let them through unchecked.
        var first = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        var second = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        bank.Answer(first, AcquirerOutcome.Approved);
        bank.Answer(second, AcquirerOutcome.Approved);
        antifraud.AnswerInTurn(first, AntifraudOutcome.Unknown, AntifraudOutcome.Allow);   // no decision at first, then one
        antifraud.Answer(second, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // The bank approved, so the payment is authorized, and it waits there for a decision: no fail open. One check
        // without a decision holds back that payment alone: the pass goes on with the next one.
        Assert.Equal("authorized", await db.GetStatusAsync(first, Ct));
        Assert.Equal("captured", await db.GetStatusAsync(second, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));    // the event of the second one only
        var pass = Assert.Single(host.Passes);
        Assert.NotEqual(ActivityStatusCode.Error, pass.Status);
        Assert.Equal(1, Tag(pass, "recovery.skipped"));
        Assert.Equal(1, Tag(pass, "recovery.captured"));
        Assert.Empty(host.FailOpen.GetMeasurementSnapshot());
        var left = Assert.Single(host.LeftInProgress.GetMeasurementSnapshot());
        Assert.Equal("antifraud", left.Tags["waits_for"]);
        Assert.Equal("recovery", left.Tags["path"]);

        // The next check, after the pause of the payment, goes on from 'authorized': the antifraud only, not the bank again.
        await MakeDueAsync(first);
        await host.AdvanceUntilAsync(async () => await db.GetStatusAsync(first, Ct) == "captured");

        Assert.Equal(1, bank.LookupsFor(first));
        Assert.Equal(2, antifraud.ChecksFor(first));
        Assert.Equal(1, antifraud.ChecksFor(second));
        Assert.DoesNotContain(host.Logs.GetSnapshot(), r => r.Message.StartsWith("Antifraud unavailable", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Open_Circuit_Of_The_Antifraud_Stops_The_Pass_And_Recovery_Retries_After_Interval()
    {
        var first = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), "authorized", Ct);
        var second = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        antifraud.AnswerInTurn(first, AntifraudDecision.Unavailable, ScriptedAntifraud.Decision(AntifraudOutcome.Allow));  // down, then back
        antifraud.Answer(second, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // The circuit is open, so the antifraud is down: the rest of the pass is skipped without asking it again.
        Assert.Equal(0, antifraud.ChecksFor(second));
        Assert.Equal("authorized", await db.GetStatusAsync(first, Ct));
        Assert.Equal("authorized", await db.GetStatusAsync(second, Ct));

        var pass = Assert.Single(host.Passes);
        Assert.Equal(ActivityStatusCode.Error, pass.Status);
        Assert.Equal(2, Tag(pass, "recovery.skipped"));

        await host.AdvanceUntilAsync(async () => await db.GetStatusAsync(second, Ct) == "captured");

        Assert.Equal("captured", await db.GetStatusAsync(first, Ct));
        Assert.Equal(2, antifraud.ChecksFor(first));
        Assert.Contains(host.Logs.GetSnapshot(), r => r.Level == LogLevel.Warning && r.Message.StartsWith("Antifraud unavailable", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Open_Circuit_Of_The_Antifraud_Does_Not_Hold_Back_The_Payments_That_Need_The_Bank()
    {
        // More payments than a batch wait for the antifraud, and they are the oldest.
        const int BatchSize = 3;
        var waiting = new List<Guid>();
        for (var i = 0; i <= BatchSize; i++)
            waiting.Add(await db.InsertPaymentAsync(TimeSpan.FromMinutes(5), "authorized", Ct));
        var owed = await db.InsertPaymentAsync(TimeSpan.FromMinutes(4), "authorized", Ct);
        Assert.True(await new PaymentStore(db.DataSource).MarkDeniedAsync(owed, "42", Ct));
        var approved = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), cancellationToken: Ct);
        var declined = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        foreach (var id in waiting.Append(approved))
            antifraud.AnswerInTurn(id, AntifraudDecision.Unavailable);
        bank.AnswerVoid(owed, VoidOutcome.Voided);
        bank.Answer(approved, AcquirerOutcome.Approved);
        bank.Answer(declined, AcquirerOutcome.Declined);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: BatchSize, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(3);

        Assert.Equal(1, bank.VoidsFor(owed));
        Assert.Equal("declined", await db.GetStatusAsync(declined, Ct));    // after the approved one: its check stopped nothing
        Assert.Equal("authorized", await db.GetStatusAsync(approved, Ct));  // from here on it waits for the antifraud
        Assert.Equal(ActivityStatusCode.Unset, PassOf(host, "bank").Status);
        Assert.Equal(ActivityStatusCode.Unset, PassOf(host, "bank_void").Status);
        Assert.Equal(ActivityStatusCode.Error, PassOf(host, "antifraud").Status);
        Assert.DoesNotContain(host.Logs.GetSnapshot(), r => r.Message.StartsWith("Bank unavailable", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Open_Circuit_Of_The_Bank_Does_Not_Hold_Back_The_Payments_That_Need_The_Antifraud()
    {
        var created = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        var authorized = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        bank.DownThenAnswer(created, AcquirerOutcome.Approved);
        antifraud.Answer(authorized, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 1, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(2);

        Assert.Equal("created", await db.GetStatusAsync(created, Ct));
        Assert.Equal("captured", await db.GetStatusAsync(authorized, Ct));
        Assert.Equal(ActivityStatusCode.Error, PassOf(host, "bank").Status);
        Assert.Equal(ActivityStatusCode.Unset, PassOf(host, "antifraud").Status);
    }

    [Fact]
    public async Task Open_Circuit_Of_The_Lookups_Does_Not_Hold_Back_The_Voids()
    {
        // More payments than a batch wait for a decision of the bank, and they are the oldest.
        const int BatchSize = 2;
        var waiting = new List<Guid>();
        for (var i = 0; i <= BatchSize; i++)
            waiting.Add(await db.InsertPaymentAsync(TimeSpan.FromMinutes(5), cancellationToken: Ct));
        foreach (var id in waiting)
            bank.Script(id, _ => Task.FromResult<AcquirerDecision?>(AcquirerDecision.Unavailable));
        var owed = await OwedVoidAsync(Stale);
        bank.AnswerVoid(owed, VoidOutcome.Voided);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: BatchSize, cancellationToken: Ct);
        await host.WaitForPassesAsync(2);

        Assert.Equal(1, bank.VoidsFor(owed));
        Assert.Equal((long)waiting.Count, await db.CountPendingAsync(Ct));      // the debt is paid, the others still wait
        Assert.Equal(ActivityStatusCode.Error, PassOf(host, "bank").Status);
        Assert.Equal(1, Tag(PassOf(host, "bank_void"), "recovery.voided"));
    }

    [Fact]
    public async Task Void_Of_A_Large_Merchant_Gets_Through_While_The_Shared_Circuit_Is_Open()
    {
        // The real pipelines: failed lookups open the circuit that all merchants without a quota of their own share.
        var stub = new StubBankHandler();
        using var acquirer = new AcquirerHost(stub);
        stub.Status(HttpStatusCode.InternalServerError);
        for (var i = 0; i < acquirer.CircuitMinimumThroughput / acquirer.Attempts + 1; i++)
            await acquirer.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct);
        stub.Decide("voided");
        var before = stub.Requests.Count;

        var created = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), cancellationToken: Ct);
        var small = await OwedVoidAsync(TimeSpan.FromMinutes(2));               // before the large one: does not stop it
        var large = await OwedVoidAsync(Stale);
        await ExecuteAsync($"UPDATE payments SET merchant_id = {AcquirerHost.LargeMerchant} WHERE id = $1", large);

        await using var host = await RecoveryHost.StartAsync(db, acquirer.Acquirer, time, cancellationToken: Ct);
        await host.WaitForPassesAsync(2);

        var request = Assert.Single(stub.Requests.Skip(before));
        Assert.Equal($"/v1/authorizations/{large}/void", request.Path);
        Assert.Equal(2L, await db.CountPendingAsync(Ct));                       // the large merchant's debt is paid
        Assert.Equal("created", await db.GetStatusAsync(created, Ct));
        await AssertPostponedAsync(small, pauseSeconds: 30);                    // refused by our own breaker: no attempt
        Assert.Equal(ActivityStatusCode.Error, PassOf(host, "bank").Status);
        Assert.Equal(ActivityStatusCode.Unset, PassOf(host, "bank_void").Status);
    }

    [Fact]
    public async Task Voids_Refused_By_An_Open_Circuit_Never_Go_To_Manual_Review()
    {
        var owed = await OwedVoidAsync(TimeSpan.FromMinutes(10));
        bank.AnswerVoid(owed, VoidOutcome.Unavailable);

        await using var host = await RecoveryHost.StartAsync(db, bank, time, cancellationToken: Ct);

        for (var sent = 1; sent <= 6; sent++)       // one more than the attempts that lead to manual review
        {
            var expected = sent;
            await host.AdvanceUntilAsync(() => Task.FromResult(host.Passes.Count >= expected));
            Assert.Equal(sent, bank.VoidsFor(owed));
            await AssertPostponedAsync(owed, pauseSeconds: 30);
            await MakeDueAsync(owed);
        }
    }

    [Fact]
    public async Task Full_Batch_Of_Checks_Without_A_Decision_Is_Postponed_And_Does_Not_Block_Newer_Payments()
    {
        var silent = new[]
        {
            await db.InsertPaymentAsync(TimeSpan.FromMinutes(10), "authorized", Ct),
            await db.InsertPaymentAsync(TimeSpan.FromMinutes(10), "authorized", Ct),
        };
        var allowed = await db.InsertPaymentAsync(Stale, "authorized", Ct);
        foreach (var id in silent)
            antifraud.Answer(id, AntifraudOutcome.Unknown);
        antifraud.Answer(allowed, AntifraudOutcome.Allow);

        // The clock never moves: the next batch follows at once.
        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: silent.Length, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(2);

        Assert.Equal("captured", await db.GetStatusAsync(allowed, Ct));
        foreach (var id in silent)
        {
            Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));
            Assert.Equal(1, antifraud.ChecksFor(id));
            await AssertPostponedAsync(id, pauseSeconds: 30);       // whatever the age: ten minutes here
        }
    }

    [Theory]
    [InlineData("authorized")]      // denied: the queue of the antifraud sends the void itself
    [InlineData("created")]         // reversed: the queue of the lookups does
    public async Task Void_On_Its_Way_Is_Not_Sent_Again_By_The_Queue_Of_The_Voids(string status)
    {
        var denied = await db.InsertPaymentAsync(Stale, status, Ct);
        antifraud.Answer(denied, AntifraudOutcome.Deny);
        bank.NoDecision(denied);
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answered = new TaskCompletionSource<VoidOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        bank.ScriptVoid(denied, () =>
        {
            sent.TrySetResult();
            return answered.Task;
        });

        await using var host = await RecoveryHost.StartAsync(db, bank, time, antifraud: antifraud, cancellationToken: Ct);
        await sent.Task.WaitAsync(Eventually.DefaultTimeout, Ct);

        // 'voided' with its debt is in the queue of the voids now, which looks for payments again and again meanwhile.
        for (var i = 0; i < 3; i++)
        {
            time.Advance(RecoveryHost.Interval);
            await Task.Delay(TimeSpan.FromMilliseconds(100), Ct);
        }
        answered.SetResult(VoidOutcome.Voided);
        await host.WaitForPassesAsync(1);

        Assert.Equal(1, bank.VoidsFor(denied));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Payment_Put_Off_While_Another_Queue_Has_Just_Read_It_Is_Not_Taken_From_That_Stale_Result()
    {
        // One payment per batch: the queue of the antifraud takes the second one at once after the first.
        var denied = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), "authorized", Ct);
        var next = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), "authorized", Ct);
        var voidSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readByVoids = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nextChecked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        antifraud.Answer(denied, AntifraudOutcome.Deny);
        antifraud.Script(next, () =>
        {
            nextChecked.TrySetResult();
            return Task.FromResult(ScriptedAntifraud.Decision(AntifraudOutcome.Allow));
        });
        bank.ScriptVoid(denied, async () =>
        {
            // No answer, but only once the queue of the voids has read this payment as due.
            voidSent.TrySetResult();
            await readByVoids.Task.WaitAsync(Eventually.DefaultTimeout, Ct);
            return VoidOutcome.Unknown;
        });

        // The queue of the voids stands still with that result for as long as the other one needs to put the payment off
        // and to go on to the next batch. It must not be able to: the wait ends with the timeout.
        var wentOn = false;
        async Task HoldTheVoids(RecoveryDependency queue, IReadOnlyList<Payment> found)
        {
            if (queue != RecoveryDependency.BankVoid || readByVoids.Task.IsCompleted || found.All(payment => payment.Id != denied))
                return;

            readByVoids.SetResult();
            wentOn = await Task.WhenAny(nextChecked.Task, Task.Delay(TimeSpan.FromSeconds(1), Ct)) == nextChecked.Task;
        }

        await using var host = await RecoveryHost.StartAsync(
            db, bank, time, batchSize: 1, antifraud: antifraud, afterQuery: HoldTheVoids, cancellationToken: Ct);
        await voidSent.Task.WaitAsync(Eventually.DefaultTimeout, Ct);
        await host.AdvanceUntilAsync(async () => await db.GetStatusAsync(next, Ct) == "captured");

        // Time for a pass of the queue of the voids, if it had taken the payment.
        await Task.Delay(TimeSpan.FromMilliseconds(300), Ct);
        Assert.False(wentOn);
        Assert.Equal(1, bank.VoidsFor(denied));
    }

    [Fact]
    public async Task Age_Of_The_Oldest_Authorized_Payment_Grows_Until_It_Is_Finished()
    {
        // The gauge counts the age by the clock of the service, here the fake one: it starts at the real time.
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var authorized = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), "authorized", Ct);
        antifraud.AnswerInTurn(authorized, AntifraudOutcome.Unknown, AntifraudOutcome.Allow);

        await using var host = await RecoveryHost.StartAsync(db, bank, clock, antifraud: antifraud, cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        // Recovery looks at its queue after the pass, so after its span has ended: wait for the gauge itself.
        await Eventually.WaitUntilAsync(() => OldestAges(host)["authorized"] > 0);

        // The antifraud is silent: the payment waits, two minutes old. No payment waits in 'created'.
        var ages = OldestAges(host);
        Assert.InRange(ages["authorized"], 119, 150);
        Assert.Equal(0, ages["created"]);

        // Captured on a later pass, and the pass after it reports no payment waiting.
        await MakeDueAsync(authorized);
        await host.AdvanceUntilAsync(async () => await db.GetStatusAsync(authorized, Ct) == "captured" && OldestAges(host)["authorized"] == 0);
    }

    [Fact]
    public async Task Age_Of_The_Oldest_Owed_Void_Is_Reported_Until_A_Person_Has_To_Look()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var owed = await OwedVoidAsync(TimeSpan.FromMinutes(2));
        bank.AnswerVoid(owed, VoidOutcome.Unavailable);

        await using var host = await RecoveryHost.StartAsync(db, bank, clock, cancellationToken: Ct);
        await Eventually.WaitUntilAsync(() => OldestAges(host)["void_owed"] > 0);

        var ages = OldestAges(host);
        Assert.InRange(ages["void_owed"], 119, 150);
        Assert.Equal(0, ages["created"]);
        Assert.Equal(0, ages["authorized"]);

        // In manual review recovery sends the void no more, and another alert tells of the payment.
        await ExecuteAsync("UPDATE pending_payments SET manual_review = true WHERE id = $1", owed);
        await host.AdvanceUntilAsync(() => Task.FromResult(OldestAges(host)["void_owed"] == 0));
    }

    [Fact]
    public async Task Oldest_Payments_Are_Recovered_First()
    {
        // Inserted out of order, so the order of the lookups can only come from created_at.
        var newest = await db.InsertPaymentAsync(TimeSpan.FromMinutes(1), cancellationToken: Ct);
        var oldest = await db.InsertPaymentAsync(TimeSpan.FromMinutes(3), cancellationToken: Ct);
        var middle = await db.InsertPaymentAsync(TimeSpan.FromMinutes(2), cancellationToken: Ct);
        foreach (var id in new[] { newest, oldest, middle })
            bank.Answer(id, AcquirerOutcome.Approved);

        // Two per batch: the first pass takes the two oldest, the second one the newest.
        await using var host = await RecoveryHost.StartAsync(db, bank, time, batchSize: 2, cancellationToken: Ct);
        await host.WaitForPassesAsync(2);

        Assert.Equal(new[] { oldest, middle, newest }, bank.LookupOrder);
    }

    // The pause of a postponed payment is counted by the clock of Postgres, which a test cannot move.
    private Task MakeDueAsync(Guid id) => ExecuteAsync("UPDATE pending_payments SET retry_after = NULL WHERE id = $1", id);

    // 'voided' in the database, and the bank has not heard of it.
    private async Task<Guid> OwedVoidAsync(TimeSpan age)
    {
        var id = await db.InsertPaymentAsync(age, "authorized", Ct);
        Assert.True(await new PaymentStore(db.DataSource).MarkDeniedAsync(id, "42", Ct));
        return id;
    }

    private async Task ExecuteAsync(string sql, Guid id)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await command.ExecuteNonQueryAsync(Ct);
    }

    private static Activity PassOf(RecoveryHost host, string queue) =>
        Assert.Single(host.Passes, pass => (string?)pass.GetTagItem("recovery.queue") == queue);

    private static int Tag(Activity span, string name) => (int)span.GetTagItem(name)!;

    private static (object?, object?) OutcomeAndPath(CollectedMeasurement<long> measurement) =>
        (measurement.Tags["outcome"], measurement.Tags["path"]);

    // A gauge is read when it is asked for: the last measurement of each status is its value now.
    private static Dictionary<string, double> OldestAges(RecoveryHost host)
    {
        host.OldestInProgress.RecordObservableInstruments();
        return host.OldestInProgress.GetMeasurementSnapshot()
            .GroupBy(m => (string)m.Tags["status"]!)
            .ToDictionary(g => g.Key, g => g.Last().Value);
    }
}
