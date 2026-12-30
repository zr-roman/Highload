using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// What the transitions of the saga in PaymentStore write, on a real Postgres: the queue of recovery and the outbox
/// change in the same statement. Every final status writes one event, built from the row: a capture its PaymentCaptured,
/// a decline or a void its PaymentFinalized. From which status each transition goes is in
/// <see cref="PaymentTransitionTableTests"/>.
/// </summary>
[Collection("Postgres")]
public sealed class PaymentStoreTests(PostgresFixture db) : IAsyncLifetime
{
    // The age of a payment plays no part here, the helper only needs one.
    private static readonly TimeSpan Age = TimeSpan.FromSeconds(1);

    private readonly PaymentStore store = new(db.DataSource);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Authorized_Payment_Stays_In_The_Queue_Of_Recovery()
    {
        var id = await db.InsertPaymentAsync(Age, "created", Ct);

        Assert.True(await store.MarkAuthorizedAsync(id, Ct));

        // Not final: if the process dies before the antifraud decides, recovery finds the payment in the queue.
        Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountPendingAsync(Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Ct));
    }

    [Fact]
    public async Task Commit_That_Does_Not_Wait_For_The_Disk_Is_That_Of_Authorized_Alone()
    {
        // One connection, and nobody resets it between its users: as in Payments.Api, where a setting left behind would
        // reach the insert and the final statuses. Testcontainers starts Postgres with synchronous_commit off.
        await using var connection = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            MaxPoolSize = 1,
            NoResetOnClose = true,
            Options = "-c synchronous_commit=on",
        }.ConnectionString);
        var hurried = new PaymentStore(connection, Options.Create(new PaymentStoreOptions { AsyncAuthorizedCommit = true }));
        await using var setting = connection.CreateCommand("SHOW synchronous_commit");
        var id = await db.InsertPaymentAsync(Age, "created", Ct);
        Guid[] others = [await db.InsertPaymentAsync(Age, "created", Ct), await db.InsertPaymentAsync(Age, "created", Ct)];

        Assert.True(await hurried.MarkAuthorizedAsync(id, Ct));
        Assert.False(await hurried.MarkAuthorizedAsync(id, Ct));       // it tells the same as the one that waits
        Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));
        Assert.Equal("on", await setting.ExecuteScalarAsync(Ct));

        Assert.Equal(others.ToHashSet(), await hurried.MarkAuthorizedBatchAsync([id, .. others], Ct));
        Assert.Empty(await hurried.MarkAuthorizedBatchAsync(others, Ct));
        Assert.Equal("on", await setting.ExecuteScalarAsync(Ct));
    }

    [Fact]
    public async Task Captured_Payment_Gets_Its_Fee_And_One_Event_Built_From_Its_Row()
    {
        var id = await db.InsertPaymentAsync(Age, "authorized", Ct);

        var returned = await store.MarkCapturedAsync(id, 3_000, "42:3", Ct);

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(3_000L, await db.GetFeeAsync(id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));   // the history reads this one too

        // The event the ledger books, read back with the serializer it uses: what the row says, created_at included,
        // and the same as the caller got back.
        var (key, payload) = Assert.Single(await db.OutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal("42:3", key);
        var captured = JsonSerializer.Deserialize(payload, ContractsJson.Default.PaymentCaptured);
        Assert.Equal(await db.CapturedFromRowAsync(id, Ct), captured);
        Assert.Equal(captured, returned);
    }

    [Fact]
    public async Task Declined_Payment_Leaves_The_Queue_With_A_Finalized_Event_Only()
    {
        var id = await db.InsertPaymentAsync(Age, "created", Ct);

        Assert.True(await store.MarkDeclinedAsync(id, "42", Ct));

        Assert.Equal("declined", await db.GetStatusAsync(id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));   // no money moved: nothing for the ledger
        await AssertFinalizedEventAsync(id, "42", PaymentFinalStatus.Declined);
    }

    [Theory]
    [InlineData("created")]
    [InlineData("authorized")]
    public async Task Voided_Payment_Leaves_The_Queue_With_A_Finalized_Event_Only(string status)
    {
        var id = await db.InsertPaymentAsync(Age, status, Ct);

        Assert.True(await store.MarkVoidedAsync(id, "42", Ct));

        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));      // final: recovery has nothing left to do
        Assert.Equal(0L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));   // no money moved: nothing for the ledger
        Assert.Null(await db.GetFeeAsync(id, Ct));             // and no fee
        await AssertFinalizedEventAsync(id, "42", PaymentFinalStatus.Voided);
    }

    [Fact]
    public async Task Second_Void_Of_A_Payment_Returns_False()
    {
        var id = await db.InsertPaymentAsync(Age, "authorized", Ct);
        Assert.True(await store.MarkVoidedAsync(id, "42", Ct));

        // A second writer of the same outcome, the endpoint and recovery for one payment: the second one learns that
        // the payment is already settled and records nothing, its event neither.
        Assert.False(await store.MarkVoidedAsync(id, "42", Ct));

        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
    }

    [Fact]
    public async Task Reversed_Payment_Stays_In_The_Queue_With_Its_Debt_Until_It_Is_Settled()
    {
        var id = await db.InsertPaymentAsync(Age, "created", Ct);

        Assert.True(await store.MarkReversedAsync(id, "42", Ct));

        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        await AssertFinalizedEventAsync(id, "42", PaymentFinalStatus.Voided);
        Assert.Equal(id, Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, TimeSpan.Zero, 10, Ct)).Id);

        await store.SettleVoidAsync(id, Ct);
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Theory]
    [InlineData("authorized")]
    [InlineData("created")]         // 'authorized' lost in a crash of Postgres
    public async Task Denied_Payment_Owes_Its_Void_And_Can_No_Longer_Be_Captured(string status)
    {
        var id = await db.InsertPaymentAsync(Age, status, Ct);

        Assert.True(await store.MarkDeniedAsync(id, "42", Ct));

        Assert.False(await store.MarkAuthorizedAsync(id, Ct));
        Assert.Null(await store.MarkCapturedAsync(id, 3_000, "42", Ct));
        Assert.False(await store.MarkDeniedAsync(id, "42", Ct));
        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        await AssertFinalizedEventAsync(id, "42", PaymentFinalStatus.Voided);
        Assert.Equal(id, Assert.Single(await store.FindStaleInProgressAsync(RecoveryDependency.BankVoid, TimeSpan.Zero, 10, Ct)).Id);

        await store.SettleVoidAsync(id, Ct);
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Settling_A_Void_Nobody_Owes_Leaves_The_Payment_In_The_Queue()
    {
        var id = await db.InsertPaymentAsync(Age, "authorized", Ct);

        await store.SettleVoidAsync(id, Ct);

        Assert.Equal(1L, await db.CountPendingAsync(Ct));
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]       // not sampled: its span is kept nowhere, and the event does not refer to it
    [InlineData(true, false)]       // switched off
    public async Task Every_Event_Has_The_Trace_It_Was_Written_In(bool sampled, bool on)
    {
        var traced = new PaymentStore(db.DataSource, Options.Create(new PaymentStoreOptions { TraceEvents = on }));
        Guid[] created = [.. await InsertAsync("created", 3)], authorized = [.. await InsertAsync("authorized", 3)];
        using var request = new Activity("request").SetIdFormat(ActivityIdFormat.W3C);
        request.ActivityTraceFlags = sampled ? ActivityTraceFlags.Recorded : ActivityTraceFlags.None;
        request.Start();

        Assert.True(await traced.MarkDeclinedAsync(created[0], "42", Ct));
        Assert.True(await traced.MarkVoidedAsync(created[1], "42", Ct));
        Assert.True(await traced.MarkReversedAsync(created[2], "42", Ct));
        Assert.NotNull(await traced.MarkCapturedAsync(authorized[0], 3_000, "42", Ct));

        // A batch is written outside the requests: each of its payments brings a trace of its own, or none.
        var other = RecordedSpans.TraceParent(RecordedSpans.NewTrace());
        await traced.MarkCapturedBatchAsync([new Capture(authorized[1], 3_000, "42", other), new Capture(authorized[2], 3_000, "42")], Ct);

        var trace = sampled && on ? request.Id : null;
        Assert.Equal(new Dictionary<Guid, string?>
        {
            [created[0]] = trace,
            [created[1]] = trace,
            [created[2]] = trace,
            [authorized[0]] = trace,
            [authorized[1]] = on ? other : null,
            [authorized[2]] = null,
        }, await db.OutboxTracesAsync(Ct));

        async Task<List<Guid>> InsertAsync(string status, int count)
        {
            var ids = new List<Guid>();
            for (var i = 0; i < count; i++)
                ids.Add(await db.InsertPaymentAsync(Age, status, Ct));
            return ids;
        }
    }

    [Theory]
    [InlineData("captured", Topics.PaymentsCaptured, "capturedAt")]
    [InlineData("declined", Topics.PaymentsFinalized, "finalizedAt")]
    [InlineData("voided", Topics.PaymentsFinalized, "finalizedAt")]
    public async Task Event_Built_By_Sql_Is_The_Reference_One_The_Consumers_Read(string status, string topic, string finalTime)
    {
        var id = await db.InsertPaymentAsync(Age, status == "captured" ? "authorized" : "created", Ct);
        switch (status)
        {
            case "captured": Assert.NotNull(await store.MarkCapturedAsync(id, 3_000, "42", Ct)); break;
            case "declined": Assert.True(await store.MarkDeclinedAsync(id, "42", Ct)); break;
            default: Assert.True(await store.MarkVoidedAsync(id, "42", Ct)); break;
        }

        var reference = JsonNode.Parse(ContractFile.Read($"payment-{status}.json"))!.AsObject();
        var (_, payload) = Assert.Single(await db.OutboxAsync(topic, Ct));
        var written = JsonNode.Parse(payload)!.AsObject();

        // The id and the times differ from run to run: their form is compared, everything else by value.
        Assert.Equal(id.ToString(), (string?)written["paymentId"]);
        written["paymentId"] = (string?)reference["paymentId"];
        foreach (var name in new[] { "createdAt", finalTime })
        {
            const string time = @"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?[+-]\d\d:\d\d$";
            Assert.Matches(time, (string?)reference[name]);
            Assert.Matches(time, (string?)written[name]);
            written[name] = (string?)reference[name];
        }

        // No field missing, renamed, added or of another type; the order does not matter. A new field goes to the file too.
        Assert.True(JsonNode.DeepEquals(reference, written), $"The reference is {reference.ToJsonString()}, the event is {payload}");
    }

    // The one PaymentFinalized of the payment, read back with the serializer its consumers use, says what the row says.
    private async Task AssertFinalizedEventAsync(Guid id, string key, string status)
    {
        Assert.Equal(1L, await db.CountOutboxAsync(Ct)); // no event in any other topic
        var (eventKey, payload) = Assert.Single(await db.OutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(key, eventKey);

        var finalized = JsonSerializer.Deserialize(payload, ContractsJson.Default.PaymentFinalized);
        Assert.Equal(await db.FinalizedFromRowAsync(id, Ct), finalized);
        Assert.Equal(status, finalized!.Status);
    }
}
