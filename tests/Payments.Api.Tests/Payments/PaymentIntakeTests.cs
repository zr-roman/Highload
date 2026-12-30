using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using Contracts;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Payments.Api.Telemetry;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// POST /payments over HTTP with a network to Postgres that loses answers: a payment whose insert was committed without
/// the request hearing of it is still the request's own, and it goes on to the bank once. With the group writes, of the
/// insert and of the transitions, and without them, the same.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentIntakeTests(PostgresFixture db) : IAsyncLifetime
{
    private const string InsertStatement = "INSERT INTO payments";

    private readonly CountingBank bank = new();
    private readonly ScriptedAntifraud antifraud = new(otherwise: AntifraudOutcome.Allow);
    private LossyProxy proxy = null!;
    private WebApplication? app;
    private NpgsqlDataSource? dataSource;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        await db.ResetAsync(Ct);
        proxy = new LossyProxy(db.ConnectionString);
    }

    public async ValueTask DisposeAsync()
    {
        if (app is not null)
            await app.DisposeAsync();
        if (dataSource is not null)
            await dataSource.DisposeAsync();
        await proxy.DisposeAsync();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Payment_Written_With_Its_Answer_Lost_Is_Authorized_Once_And_Captured(bool batching)
    {
        using var client = await StartAsync(batching);
        proxy.LoseAnswersTo(InsertStatement);

        using var response = await PayAsync(client, "order-1");

        Assert.Equal(1, proxy.Lost);
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);      // not 202 of a repeat, with nobody working on it
        var payment = await response.Content.ReadFromJsonAsync<PaymentResponse>(Ct);
        Assert.Equal("captured", payment!.Status);
        Assert.Equal(1, bank.Authorizations);
        Assert.Equal(1L, await ScalarAsync("SELECT count(*) FROM payments"));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Payment_Has_One_Time_Of_Creation_For_The_Client_The_Antifraud_And_The_Database(bool batching, bool answerLost)
    {
        using var client = await StartAsync(batching);
        if (answerLost)
            proxy.LoseAnswersTo(InsertStatement);

        using var response = await PayAsync(client, "order-1");
        var created = await response.Content.ReadFromJsonAsync<PaymentResponse>(Ct);
        var read = await client.GetFromJsonAsync<PaymentResponse>($"/payments/{created!.Id}", Ct);

        Assert.Equal(answerLost ? 1 : 0, proxy.Lost);
        var recorded = (await db.CapturedFromRowAsync(created.Id, Ct)).CreatedAt;
        Assert.Equal(recorded, created.CreatedAt);
        Assert.Equal(recorded, read!.CreatedAt);
        Assert.Equal(recorded, Assert.Single(antifraud.Checked).CreatedAt);     // recovery would send the same: one window
    }

    [Theory]
    [InlineData("WHERE id = ANY($1) AND status = 'created'")]           // the batch of 'authorized'
    [InlineData("SELECT $4, message_key")]                              // the batch of 'captured'
    public async Task Transition_Written_In_A_Batch_With_Its_Answer_Lost_Does_Not_Stop_The_Saga(string statement)
    {
        using var client = await StartAsync(batching: true);
        proxy.LoseAnswersTo(statement);

        using var response = await PayAsync(client, "order-1");

        Assert.Equal(1, proxy.Lost);
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var payment = await response.Content.ReadFromJsonAsync<PaymentResponse>(Ct);
        Assert.Equal(("captured", 3000L), (payment!.Status, payment.Fee));
        Assert.Equal(1, bank.Authorizations);
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Ct));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Payment_With_Both_Answers_Lost_Is_An_Error_And_Waits_For_Recovery(bool batching)
    {
        using var client = await StartAsync(batching);
        proxy.LoseAnswersTo(InsertStatement, count: 2);

        using var failed = await PayAsync(client, "order-1");

        // Nobody asked the bank, so nothing is held; recovery will reverse the payment, and the client may repeat.
        Assert.Equal(HttpStatusCode.InternalServerError, failed.StatusCode);
        Assert.Equal(0, bank.Authorizations);
        Assert.Equal(1L, await db.CountPendingAsync(Ct));

        using var repeated = await PayAsync(client, "order-1");
        Assert.Equal(HttpStatusCode.Accepted, repeated.StatusCode);     // another id: another request's payment, in progress
        Assert.Equal(0, bank.Authorizations);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Copies_Of_A_Request_Make_One_Payment_Whatever_Answers_Are_Lost(bool batching)
    {
        using var client = await StartAsync(batching);
        proxy.LoseAnswersTo(InsertStatement);

        var responses = await Task.WhenAll(Enumerable.Range(0, 40).Select(i => PayAsync(client, $"order-{i / 2}")));

        // Of each two copies one is the payment, the other a repeat of it: 202 while it is on its way, 200 after.
        Assert.Equal(20, responses.Count(response => response.StatusCode == HttpStatusCode.Created));
        Assert.All(responses, response => Assert.True(
            response.StatusCode is HttpStatusCode.Created or HttpStatusCode.Accepted or HttpStatusCode.OK, $"{response.StatusCode}"));
        Assert.Equal(20, bank.Authorizations);
        Assert.Equal(20L, await ScalarAsync("SELECT count(*) FROM payments WHERE status = 'captured'"));
        foreach (var response in responses)
            response.Dispose();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Same_Key_With_Another_Amount_Is_Refused(bool batching)
    {
        using var client = await StartAsync(batching);
        using var first = await PayAsync(client, "order-1");
        using var repeated = await PayAsync(client, "order-1");
        using var other = await PayAsync(client, "order-1", amount: 999);

        Assert.Equal(HttpStatusCode.Created, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, repeated.StatusCode);
        Assert.Equal(HttpStatusCode.UnprocessableEntity, other.StatusCode);
        Assert.Equal(1, bank.Authorizations);
    }

    [Fact]
    public async Task Full_Queue_Is_Answered_503_With_Retry_After_And_Nothing_Is_Written()
    {
        using var client = await StartAsync(batching: true);
        var batcher = app!.Services.GetRequiredService<PaymentInsertBatcher>();
        await batcher.StopAsync(Ct);                                    // it takes no more payments, as a full one

        using var response = await PayAsync(client, "order-1");

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Equal(TimeSpan.FromSeconds(1), response.Headers.RetryAfter?.Delta);
        Assert.Equal(0, bank.Authorizations);
        Assert.Equal(0L, await ScalarAsync("SELECT count(*) FROM payments"));
    }

    [Fact]
    public async Task Client_Gone_While_Its_Batch_Is_Being_Written_Leaves_A_Payment_That_Is_Finished()
    {
        using var client = await StartAsync(batching: true);
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await other.BeginTransactionAsync(Ct);
        await using (var hold = new NpgsqlCommand("LOCK TABLE payments", other, transaction))
            await hold.ExecuteNonQueryAsync(Ct);
        using var patience = new CancellationTokenSource();

        var request = PayAsync(client, "order-1", cancellationToken: patience.Token);
        await Eventually.WaitUntilAsync(async () => await ScalarAsync(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO payments%' AND pid <> pg_backend_pid()") == 1);
        await patience.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        await Task.Delay(100, Ct);                                      // for the server to notice
        await transaction.RollbackAsync(Ct);

        await Eventually.WaitUntilAsync(async () => await ScalarAsync("SELECT count(*) FROM payments WHERE status = 'captured'") == 1);
        Assert.Equal(1, bank.Authorizations);
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Writer_That_Dies_Answers_Its_Requests_At_Once_And_Does_Not_Hold_Back_The_Stop()
    {
        using var client = await StartAsync(batching: true, new ClockWithoutShortTimers());
        var started = Stopwatch.GetTimestamp();

        using var response = await PayAsync(client, "order-1");
        await app!.StopAsync(Ct);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        Assert.True(app.Lifetime.ApplicationStopping.IsCancellationRequested);
        Assert.InRange(Stopwatch.GetElapsedTime(started).TotalSeconds, 0, 10);      // not the 30 s of the timeout of the host
        Assert.Equal(0L, await ScalarAsync("SELECT count(*) FROM payments"));
    }

    // The endpoint as Program.cs maps it, on a port of its own, with the database behind the proxy.
    private async Task<HttpClient> StartAsync(bool batching, TimeProvider? clock = null)
    {
        dataSource = NpgsqlDataSource.Create(proxy.ConnectionString);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["InsertBatching:Enabled"] = $"{batching}",
            ["TransitionBatching:Enabled"] = $"{batching}",
        });
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Logging.ClearProviders();
        builder.Services
            .AddMetrics()
            .AddSingleton(dataSource)
            .AddSingleton(clock ?? TimeProvider.System)
            .AddSingleton<IAcquirer>(bank)
            .AddSingleton<IAntifraud>(antifraud)
            .AddSingleton<IMerchantRateLimitStore, NoLimitStore>()
            .AddSingleton<RedisCircuitBreaker>()
            .AddSingleton<LocalMerchantLimiter>()
            .AddSingleton<PaymentStore>()
            .AddSingleton<PaymentList>()
            .AddSingleton<MerchantQuotas>()
            .AddSingleton<PaymentCompletion>()
            .AddSingleton<PaymentsMetrics>()
            .AddPaymentIntake(builder.Configuration.GetSection("InsertBatching"))
            .AddPaymentTransitions(builder.Configuration.GetSection("TransitionBatching"))
            .AddTransient<PaymentSaga>();
        builder.Services.AddOptions<FeeOptions>();
        builder.Services.AddOptions<AntifraudOptions>();
        builder.Services.Configure<MerchantRateLimitOptions>(options => options.Enabled = false);

        app = builder.Build();
        app.MapPaymentEndpoints();
        await app.StartAsync(Ct);
        return new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
    }

    private static async Task<HttpResponseMessage> PayAsync(
        HttpClient client, string key, long amount = 150_000, CancellationToken? cancellationToken = null)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/payments")
        {
            Content = JsonContent.Create(new CreatePaymentRequest(42, amount, "RUB")),
            Headers = { { "Idempotency-Key", key } },
        };
        return await client.SendAsync(request, cancellationToken ?? Ct);
    }

    private async Task<long> ScalarAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    /// <summary>Approves everything after a while and counts what it was asked, repeats included.</summary>
    private sealed class CountingBank : IAcquirer
    {
        private int authorizations;

        public int Authorizations => Volatile.Read(ref authorizations);

        public async Task<AcquirerDecision> AuthorizeAsync(Payment payment, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref authorizations);
            await Task.Delay(20, cancellationToken);
            return new AcquirerDecision(AcquirerOutcome.Approved);
        }

        public Task<AcquirerDecision?> FindDecisionAsync(Guid paymentId, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<VoidOutcome> VoidAsync(Payment payment, CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    /// <summary>
    /// The window of a batch cannot be waited for, everything else of the service can. And its time stands still: a writer
    /// that comes to a payment late would find the window over already, and would not wait.
    /// </summary>
    private sealed class ClockWithoutShortTimers : TimeProvider
    {
        public override long GetTimestamp() => 0;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            dueTime > TimeSpan.Zero && dueTime <= InsertBatchingOptions.MaxWindow
                ? throw new InvalidOperationException("No timer")
                : base.CreateTimer(callback, state, dueTime, period);
    }

    private sealed class NoLimitStore : IMerchantRateLimitStore
    {
        public Task<RateLimitDecision> TryTakeAsync(string bucket, double tokensPerSecond, int burst) =>
            throw new NotSupportedException("The limiter is off");
    }
}
