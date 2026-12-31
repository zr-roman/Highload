using System.Net;
using System.Text.Json;
using Payments.Api.Acquiring;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Acquiring;

/// <summary>
/// HttpAcquirer with the real resilience pipeline over a stub bank, without the network: what each answer
/// of the bank becomes, and how retries, timeouts and the circuit breaker treat failures. The expected counts come from
/// the service's settings. The clock of the pipeline moves only in <see cref="RunIntoTheTimeoutsAsync"/>.
/// </summary>
public sealed class HttpAcquirerTests : IDisposable
{
    private const string AnotherPayment = "0192f0c8-0000-7000-8000-000000000001";

    private readonly StubBankHandler bank = new();
    private readonly AcquirerHost host;

    public HttpAcquirerTests() => host = new AcquirerHost(bank);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => host.Dispose();

    [Theory]
    [InlineData("approved", AcquirerOutcome.Approved)]
    [InlineData("declined", AcquirerOutcome.Declined)]
    [InlineData("voided", AcquirerOutcome.Voided)]      // a repeated authorization of a voided payment
    public async Task Bank_Decision_Becomes_The_Outcome(string status, AcquirerOutcome outcome)
    {
        bank.Decide(status, authorizationCode: "A-123");

        var decision = await host.Acquirer.AuthorizeAsync(NewPayment(), Ct);

        Assert.Equal(new AcquirerDecision(outcome, "A-123"), decision);
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Authorization_Is_A_Post_With_The_Payment()
    {
        var payment = NewPayment();
        bank.Decide("approved");

        await host.Acquirer.AuthorizeAsync(payment, Ct);

        // The contract with the Go emulator: the path and the camelCase fields.
        var request = Assert.Single(bank.Requests);
        Assert.Equal(HttpMethod.Post, request.Method);
        Assert.Equal("/v1/authorizations", request.Path);

        using var body = JsonDocument.Parse(request.Body!);
        Assert.Equal(payment.Id, body.RootElement.GetProperty("paymentId").GetGuid());
        Assert.Equal(payment.MerchantId, body.RootElement.GetProperty("merchantId").GetInt64());
        Assert.Equal(payment.Amount, body.RootElement.GetProperty("amount").GetInt64());
        Assert.Equal(payment.Currency, body.RootElement.GetProperty("currency").GetString());
    }

    [Fact]
    public async Task Bank_Error_Is_Retried_With_The_Same_Payment()
    {
        var payment = NewPayment();
        bank.Status(HttpStatusCode.InternalServerError).Decide("approved");

        var decision = await host.Acquirer.AuthorizeAsync(payment, Ct);

        Assert.Equal(AcquirerOutcome.Approved, decision.Outcome);
        Assert.Equal(2, bank.Requests.Count);

        // The retry repeats the same authorization. Safe only because the bank is idempotent by paymentId.
        Assert.All(bank.Requests, request => Assert.Equal(payment.Id, PaymentIdOf(request)));
    }

    [Theory]
    [InlineData(HttpStatusCode.InternalServerError)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    public async Task Bank_That_Keeps_Failing_Gives_Unknown_After_Every_Attempt(HttpStatusCode status)
    {
        bank.Status(status);

        var decision = await host.Acquirer.AuthorizeAsync(NewPayment(), Ct);

        Assert.Equal(AcquirerOutcome.Unknown, decision.Outcome);
        Assert.Equal(host.Attempts, bank.Requests.Count);
    }

    [Fact]
    public async Task Unreachable_Bank_Gives_Unknown_After_Every_Attempt()
    {
        bank.Unreachable();

        var decision = await host.Acquirer.AuthorizeAsync(NewPayment(), Ct);

        Assert.Equal(AcquirerOutcome.Unknown, decision.Outcome);
        Assert.Equal(host.Attempts, bank.Requests.Count);
    }

    [Fact]
    public async Task Hanging_Bank_Gives_Unknown_Before_The_Total_Timeout()
    {
        bank.Hang();

        var (decision, elapsed) = await RunIntoTheTimeoutsAsync(host.Acquirer.AuthorizeAsync(NewPayment(), Ct));

        // Every attempt ran into the attempt timeout and was retried; the whole call stayed within the total timeout.
        Assert.Equal(AcquirerOutcome.Unknown, decision.Outcome);
        Assert.Equal(host.Attempts, bank.Requests.Count);
        Assert.True(elapsed < host.TotalTimeout);
    }

    [Theory]
    [InlineData(HttpStatusCode.BadRequest)]
    [InlineData(HttpStatusCode.Conflict)]
    public async Task Rejected_Authorization_Fails_At_Once_Without_Retries(HttpStatusCode status)
    {
        bank.Status(status);

        // A 4xx means our request is wrong: a retry would get the same answer, and "unknown" would be a lie.
        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.AuthorizeAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Unknown_Status_From_The_Bank_Is_A_Contract_Violation()
    {
        bank.Decide("pending");

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.AuthorizeAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);
    }

    [Theory]
    [InlineData(AnotherPayment)]
    [InlineData(null)]          // no paymentId in the answer
    public async Task Authorization_Answered_For_Another_Payment_Is_A_Contract_Violation(string? paymentId)
    {
        bank.DecideFor(paymentId, "approved");

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.AuthorizeAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Caller_Cancellation_Is_Not_An_Unknown_Outcome()
    {
        bank.Hang();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var call = host.Acquirer.AuthorizeAsync(NewPayment(), caller.Token);
        await bank.FirstRequest.WaitAsync(Ct);
        caller.Cancel();                                            // before the attempt timeout: the clock stands still

        // The caller went away: the call is cancelled, not answered with Unknown, and nothing is retried.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Circuit_Opens_After_Repeated_Failures_And_Stops_Calling_The_Bank()
    {
        bank.Status(HttpStatusCode.InternalServerError);

        // Each failing call makes Attempts attempts; these calls make enough of them to open the circuit.
        var calls = host.CircuitMinimumThroughput / host.Attempts + 1;
        for (var i = 0; i < calls; i++)
            Assert.Equal(AcquirerOutcome.Unknown, (await host.Acquirer.AuthorizeAsync(NewPayment(), Ct)).Outcome);

        // Open circuit: the call fails fast with Unknown, and the bank does not see it.
        Assert.Equal(AcquirerOutcome.Unknown, (await host.Acquirer.AuthorizeAsync(NewPayment(), Ct)).Outcome);
        Assert.Equal(host.CircuitMinimumThroughput, bank.Requests.Count);
    }

    [Fact]
    public async Task Open_Circuit_Of_A_Large_Merchant_Leaves_The_Others_Calling_The_Bank()
    {
        // The bank fails the large merchant, as BANK_ERROR_MERCHANT of the emulator does, until its circuit opens.
        bank.Status(HttpStatusCode.InternalServerError);
        var calls = host.CircuitMinimumThroughput / host.Attempts + 1;
        for (var i = 0; i < calls; i++)
            Assert.Equal(AcquirerOutcome.Unknown, (await host.Acquirer.AuthorizeAsync(NewPayment(AcquirerHost.LargeMerchant), Ct)).Outcome);

        // From here the bank approves, but the circuit of the large merchant is open: its payment does not reach the bank.
        bank.Decide("approved");
        Assert.Equal(AcquirerOutcome.Unknown, (await host.Acquirer.AuthorizeAsync(NewPayment(AcquirerHost.LargeMerchant), Ct)).Outcome);
        Assert.Equal(host.CircuitMinimumThroughput, bank.Requests.Count);

        // The other merchants share a pipeline whose circuit saw none of those failures.
        Assert.Equal(AcquirerOutcome.Approved, (await host.Acquirer.AuthorizeAsync(NewPayment(), Ct)).Outcome);
        Assert.Equal(host.CircuitMinimumThroughput + 1, bank.Requests.Count);
    }

    [Fact]
    public async Task Decision_Lookup_Returns_The_Stored_Decision()
    {
        var paymentId = Guid.NewGuid();
        bank.Decide("declined", authorizationCode: "A-7");

        var decision = await host.Acquirer.FindDecisionAsync(paymentId, Ct);

        Assert.Equal(new AcquirerDecision(AcquirerOutcome.Declined, "A-7"), decision);
        var request = Assert.Single(bank.Requests);
        Assert.Equal(HttpMethod.Get, request.Method);
        Assert.Equal($"/v1/authorizations/{paymentId}", request.Path);
    }

    [Fact]
    public async Task Decision_Lookup_Of_A_Voided_Payment_Is_Voided_Not_An_Error()
    {
        // After the void the bank keeps the authorization code and reports the payment as voided.
        bank.Decide("voided", authorizationCode: "A-9");

        var decision = await host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct);

        Assert.Equal(new AcquirerDecision(AcquirerOutcome.Voided, "A-9"), decision);
        Assert.Single(bank.Requests);       // an answer, not a failure: nothing to retry
    }

    [Theory]
    [InlineData(AnotherPayment)]
    [InlineData(null)]          // no paymentId in the answer
    public async Task Decision_Lookup_Answered_For_Another_Payment_Is_A_Contract_Violation(string? paymentId)
    {
        bank.DecideFor(paymentId, "declined");

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct));
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Missing_Decision_Is_Null_Without_Retries()
    {
        bank.Status(HttpStatusCode.NotFound);

        // 404 is an answer, not a failure: the bank never got the authorization, and recovery declines the payment.
        Assert.Null(await host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct));
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Failing_Lookup_Gives_Unknown_After_Every_Attempt()
    {
        bank.Status(HttpStatusCode.InternalServerError);

        var decision = await host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct);

        Assert.Equal(AcquirerDecision.Unknown, decision);           // about this payment only: the circuit is closed
        Assert.Equal(host.Attempts, bank.Requests.Count);
    }

    [Fact]
    public async Task Lookups_That_Keep_Failing_Open_The_Circuit_And_Tell_That_The_Bank_Is_Down()
    {
        bank.Status(HttpStatusCode.InternalServerError);

        var calls = host.CircuitMinimumThroughput / host.Attempts + 1;
        for (var i = 0; i < calls; i++)
            await host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct);

        // What stops a pass of recovery: the lookup fails fast, and the bank does not see it.
        Assert.Equal(AcquirerDecision.Unavailable, await host.Acquirer.FindDecisionAsync(Guid.NewGuid(), Ct));
        Assert.Equal(host.CircuitMinimumThroughput, bank.Requests.Count);
    }

    [Fact]
    public async Task Void_Is_A_Post_To_The_Payment_Without_A_Body()
    {
        var payment = NewPayment();
        bank.Decide("voided");

        Assert.Equal(VoidOutcome.Voided, await host.Acquirer.VoidAsync(payment, Ct));

        // The contract with the Go emulator: POST /v1/authorizations/{paymentId}/void, no body.
        var request = Assert.Single(bank.Requests);
        Assert.Equal(HttpMethod.Post, request.Method);
        Assert.Equal($"/v1/authorizations/{payment.Id}/void", request.Path);
        Assert.Null(request.Body);
    }

    [Theory]
    [InlineData(HttpStatusCode.NotFound, VoidOutcome.NotFound)]     // the bank lost the decision (emulator restart)
    [InlineData(HttpStatusCode.Conflict, VoidOutcome.Conflict)]     // the bank declined it: nothing to void
    public async Task Void_Answers_Of_The_Bank_Become_Outcomes_Without_Retries(HttpStatusCode status, VoidOutcome outcome)
    {
        bank.Status(status);

        Assert.Equal(outcome, await host.Acquirer.VoidAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);       // answers, not failures: a retry would get the same
    }

    [Fact]
    public async Task Void_Error_Is_Retried_With_The_Same_Payment()
    {
        var payment = NewPayment();
        bank.Status(HttpStatusCode.InternalServerError).Decide("voided");

        Assert.Equal(VoidOutcome.Voided, await host.Acquirer.VoidAsync(payment, Ct));

        // Safe only because the void is idempotent at the bank.
        Assert.Equal(2, bank.Requests.Count);
        Assert.All(bank.Requests, r => Assert.Equal($"/v1/authorizations/{payment.Id}/void", r.Path));
    }

    [Fact]
    public async Task Failing_Void_Gives_Unknown_After_Every_Attempt()
    {
        bank.Status(HttpStatusCode.ServiceUnavailable);

        Assert.Equal(VoidOutcome.Unknown, await host.Acquirer.VoidAsync(NewPayment(), Ct));
        Assert.Equal(host.Attempts, bank.Requests.Count);
    }

    [Fact]
    public async Task Hanging_Void_Gives_Unknown_Within_The_Total_Timeout()
    {
        bank.Hang();

        var (outcome, elapsed) = await RunIntoTheTimeoutsAsync(host.Acquirer.VoidAsync(NewPayment(), Ct));

        Assert.Equal(VoidOutcome.Unknown, outcome);
        Assert.Equal(host.Attempts, bank.Requests.Count);
        Assert.True(elapsed < host.TotalTimeout);
    }

    [Fact]
    public async Task Void_Answered_With_Another_Status_Is_A_Contract_Violation()
    {
        bank.Decide("approved");

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.VoidAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);
    }

    [Theory]
    [InlineData(AnotherPayment)]
    [InlineData(null)]          // no paymentId in the answer
    public async Task Void_Answered_For_Another_Payment_Is_A_Contract_Violation(string? paymentId)
    {
        bank.DecideFor(paymentId, "voided");

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.Acquirer.VoidAsync(NewPayment(), Ct));
        Assert.Single(bank.Requests);
    }

    [Fact]
    public async Task Failing_Voids_Of_A_Large_Merchant_Leave_The_Others_Calling_The_Bank()
    {
        // The bank fails the voids of the large merchant. While the circuit is closed, their outcome is Unknown.
        bank.Status(HttpStatusCode.InternalServerError);
        var callsBeforeItOpens = host.CircuitMinimumThroughput / host.Attempts;
        for (var i = 0; i < callsBeforeItOpens; i++)
            Assert.Equal(VoidOutcome.Unknown, await host.Acquirer.VoidAsync(NewPayment(AcquirerHost.LargeMerchant), Ct));

        // The next void meets the open circuit. With these settings its own attempts open it: the bank fails the first
        // ones, and the breaker refuses the last.
        Assert.Equal(VoidOutcome.Unavailable, await host.Acquirer.VoidAsync(NewPayment(AcquirerHost.LargeMerchant), Ct));

        // The bank answers again, but the large merchant's circuit is open: its void does not reach the bank, and
        // that is told apart from a bank without an answer.
        bank.Decide("voided");
        Assert.Equal(VoidOutcome.Unavailable, await host.Acquirer.VoidAsync(NewPayment(AcquirerHost.LargeMerchant), Ct));
        Assert.Equal(host.CircuitMinimumThroughput, bank.Requests.Count);

        // The voids went through the merchant's pipeline, not the shared one: the others still reach the bank.
        Assert.Equal(VoidOutcome.Voided, await host.Acquirer.VoidAsync(NewPayment(), Ct));
        Assert.Equal(host.CircuitMinimumThroughput + 1, bank.Requests.Count);
    }

    /// <summary>
    /// For a call to a bank that hangs: each attempt reaches the bank, and only then its timeout passes. In real time a
    /// machine busy for as long as the total timeout would spend all of it on the first attempt.
    /// </summary>
    private async Task<(T Outcome, TimeSpan Elapsed)> RunIntoTheTimeoutsAsync<T>(Task<T> call)
    {
        var started = host.Time.GetTimestamp();
        for (var attempt = 1; attempt <= host.Attempts; attempt++)
        {
            await Eventually.WaitUntilAsync(() => bank.Requests.Count == attempt || call.IsCompleted);
            host.Time.Advance(host.AttemptTimeout);
        }

        return (await call.WaitAsync(Eventually.DefaultTimeout, Ct), host.Time.GetElapsedTime(started));
    }

    private static Payment NewPayment(long merchantId = 42) =>
        new(Guid.NewGuid(), merchantId, "key", "hash", 150000, "RUB", Fee: null, PaymentStatus.Created, DateTimeOffset.UtcNow);

    private static Guid PaymentIdOf(BankRequest request)
    {
        using var body = JsonDocument.Parse(request.Body!);
        return body.RootElement.GetProperty("paymentId").GetGuid();
    }
}
