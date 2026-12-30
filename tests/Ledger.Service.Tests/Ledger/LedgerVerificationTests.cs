using System.Text;
using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Tests.Infrastructure;
using Npgsql;
using static Ledger.Service.Tests.Infrastructure.LedgerData;

namespace Ledger.Service.Tests.Ledger;

/// <summary>
/// The reconciliation with Payments.Api: each kind of difference is named, and a payment that is only late is not one.
/// The payments table here has just the columns it reads; the real schema is in the end-to-end tests.
/// </summary>
[Collection("Postgres")]
public sealed class LedgerVerificationTests(PostgresFixture db) : IAsyncLifetime
{
    private readonly LedgerWriter writer = new(db.DataSource);
    private NpgsqlDataSource payments = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        await db.ResetAsync(Ct);

        // A database of its own, as in production.
        await db.ExecuteAsync("DROP DATABASE IF EXISTS payments WITH (FORCE)", Ct);
        await db.ExecuteAsync("CREATE DATABASE payments", Ct);
        payments = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(db.ConnectionString) { Database = "payments" }.ConnectionString);

        await using var command = payments.CreateCommand(
            "CREATE TABLE payments (id uuid PRIMARY KEY, merchant_id bigint NOT NULL, amount bigint NOT NULL, fee bigint, status text NOT NULL)");
        await command.ExecuteNonQueryAsync(Ct);
    }

    public async ValueTask DisposeAsync() => await payments.DisposeAsync();

    [Fact]
    public async Task Everything_Captured_And_Booked_Verifies_Clean()
    {
        // Random ids, not UUIDv7: the first bytes take every value, so the two streams meet only if C# and Postgres
        // put uuids in the same order.
        PaymentCaptured[] all = [.. Enumerable.Range(0, 2_000).Select(i => Payment(1 + i % 7, 10_000 + i, i % 5) with { PaymentId = Guid.NewGuid() })];
        await CaptureAsync(all);
        await writer.WriteBatchAsync(3, all, Ct);

        // Not captured and not booked: none of the ledger's business.
        await InsertAsync(Payment(1), "declined");
        await InsertAsync(Payment(1), "authorized");

        var report = await VerifyAsync();

        Assert.True(report.Ok);
        Assert.Equal((2_000, 2_000, 2_000), (report.Captured, report.Booked, report.Matched));
        Assert.Equal(0, report.CaughtUpWhileWaiting);
    }

    [Fact]
    public async Task Empty_Databases_Verify_Clean()
    {
        var report = await VerifyAsync();

        Assert.True(report.Ok);
        Assert.Equal((0, 0, 0), (report.Captured, report.Booked, report.Matched));
    }

    [Fact]
    public async Task Payment_Booked_Before_The_Sub_Accounts_Matches()
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(2, [payment], Ct);
        await db.ExecuteAsync("UPDATE postings SET account_id = 'merchant:42' WHERE account_id = 'merchant:42:p2'", Ct);

        Assert.True((await VerifyAsync()).Ok);
    }

    [Fact]
    public async Task Lost_Payment_And_An_Orphan_Are_Each_Named()
    {
        var (booked, lost, orphan, declined) = (Payment(1), Payment(2), Payment(3), Payment(4));
        await CaptureAsync(booked, lost);
        await InsertAsync(declined, "declined");
        await writer.WriteBatchAsync(0, [booked, orphan, declined], Ct);

        var report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal(1, report.Matched);
        Assert.Equal(1, report.Missing);
        Assert.Equal([lost.PaymentId.ToString()], report.MissingSample);
        Assert.Equal(2, report.Orphans);
        Assert.Equal(new[] { orphan.PaymentId.ToString(), declined.PaymentId.ToString() }.Order(), report.OrphanSample.Order());
    }

    [Theory]
    [InlineData("UPDATE payments SET merchant_id = 43", "merchantId")]
    [InlineData("UPDATE payments SET amount = amount + 1", "amount, merchantAmount")]
    [InlineData("UPDATE payments SET fee = fee + 1", "fee, merchantAmount")]
    [InlineData("UPDATE payments SET fee = NULL", "fee, merchantAmount")]
    public async Task Payment_Booked_Otherwise_Than_Captured_Is_Named_With_The_Fields(string change, string fields)
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await PaymentsAsync(change);

        var report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal((0, 1), (report.Matched, report.Mismatched));
        Assert.Equal([$"{payment.PaymentId}: {fields}"], report.MismatchedSample);
    }

    [Theory]
    [InlineData("merchant:42:p0", "merchant:42:x0", "merchantAccount")]
    [InlineData("merchant:42:p0", "merchant:42:p00", "merchantAccount")]
    [InlineData("merchant:42:p0", "merchant:42:", "merchantAccount")]
    [InlineData("merchant:42:p0", "merchant:", "merchantId")]
    [InlineData("merchant:42:p0", "merchant:43:x0", "merchantId")]
    [InlineData("clearing:p0", "clearing:oops", "clearingAccount")]
    [InlineData("fee:p0", "fee:p99999999999", "feeAccount")]
    [InlineData("merchant:42:p0", "merchant:42:p1", "partition")]
    [InlineData("clearing:p0", "clearing:p1", "partition")]
    [InlineData("fee:p0", "fee:p1", "partition")]
    public async Task Posting_On_A_Wrong_Account_Is_Named(string account, string wrong, string difference)
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await db.ExecuteAsync($"UPDATE postings SET account_id = '{wrong}' WHERE account_id = '{account}'", Ct);

        var report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal([$"{payment.PaymentId}: {difference}"], report.MismatchedSample);
    }

    [Fact]
    public async Task Payment_Before_The_Sub_Accounts_Still_Has_Its_Clearing_And_Fee_Compared()
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(2, [payment], Ct);
        await db.ExecuteAsync("UPDATE postings SET account_id = 'merchant:42' WHERE account_id = 'merchant:42:p2'", Ct);
        await db.ExecuteAsync("UPDATE postings SET account_id = 'fee:p3' WHERE account_id = 'fee:p2'", Ct);

        Assert.Equal([$"{payment.PaymentId}: partition"], (await VerifyAsync()).MismatchedSample);
    }

    [Fact]
    public async Task Payment_Of_A_Partition_The_Topic_Has_Grown_By_Matches()
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(12, [payment], Ct);

        Assert.True((await VerifyAsync()).Ok);
    }

    [Theory]
    [InlineData("DELETE FROM postings WHERE account_id = 'fee:p0'")]
    [InlineData("INSERT INTO postings (payment_id, account_id, amount) SELECT payment_id, account_id, amount FROM postings")]
    [InlineData("UPDATE postings SET account_id = 'merchant:42:p0' WHERE account_id = 'fee:p0'")]     // three, but not one of each
    public async Task Payment_Without_One_Posting_Of_Each_Kind_Is_A_Mismatch(string damage)
    {
        var payment = Payment(42);
        await CaptureAsync(payment);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await db.ExecuteAsync(damage, Ct);

        var report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal([$"{payment.PaymentId}: postings"], report.MismatchedSample);
    }

    [Fact]
    public async Task Payment_Booked_During_The_Settle_Time_Is_Not_Lost_And_Is_Compared_Too()
    {
        var (late, lateAndWrong) = (Payment(1), Payment(2));
        await CaptureAsync(late, lateAndWrong);

        // The verification has closed its snapshots by the time it waits, and the consumer books meanwhile.
        var verification = new LedgerVerification(payments, db.DataSource).RunAsync(TimeSpan.FromSeconds(3), Ct);
        await Task.Delay(TimeSpan.FromSeconds(1), Ct);
        await writer.WriteBatchAsync(0, [late, lateAndWrong with { Amount = lateAndWrong.Amount + 5 }], Ct);
        var report = await verification;

        Assert.Equal((2, 1, 0), (report.CaughtUpWhileWaiting, report.Matched, report.Missing));
        Assert.Equal([$"{lateAndWrong.PaymentId}: amount, merchantAmount"], report.MismatchedSample);
    }

    [Fact]
    public async Task Of_Many_Late_Payments_Only_Those_Booked_During_The_Settle_Time_Are_Found()
    {
        // Random ids: the second pass, as the first, meets the streams only if C# and Postgres put uuids in the same order.
        PaymentCaptured[] all = [.. Enumerable.Range(0, 300).Select(i => Payment(1 + i % 7) with { PaymentId = Guid.NewGuid() })];
        PaymentCaptured[] late = [.. all.Where((_, i) => i % 3 == 0)];
        PaymentCaptured[] lost = [.. all.Where((_, i) => i % 3 == 1)];
        PaymentCaptured[] booked = [.. all.Where((_, i) => i % 3 == 2)];
        await CaptureAsync(all);
        await writer.WriteBatchAsync(0, booked, Ct);

        var verification = new LedgerVerification(payments, db.DataSource).RunAsync(TimeSpan.FromSeconds(3), Ct);
        await Task.Delay(TimeSpan.FromSeconds(1), Ct);
        await writer.WriteBatchAsync(0, late, Ct);

        // Changed by hand meanwhile: a payment with postings and no captured row any more.
        await PaymentsAsync($"UPDATE payments SET status = 'voided' WHERE id = '{late[0].PaymentId}'");
        var report = await verification;

        Assert.False(report.Ok);
        Assert.Equal((300, 100, 100, 199), (report.Captured, report.Booked, report.CaughtUpWhileWaiting, report.Matched));
        Assert.Equal(100, report.Missing);
        Assert.Subset(lost.Select(payment => payment.PaymentId.ToString()).ToHashSet(), report.MissingSample.ToHashSet());
        Assert.Equal([$"{late[0].PaymentId}: not captured any more"], report.MismatchedSample);
    }

    [Fact]
    public async Task Rejected_Events_Fail_The_Verification_Until_Their_Payments_Are_Booked()
    {
        var (rejected, lost) = (Payment(1), Payment(2));
        await CaptureAsync(rejected, lost);
        await writer.RejectAsync(
        [
            Event(0, Encoding.UTF8.GetBytes($$"""{"paymentId":"{{rejected.PaymentId}}","amount":"many"}""")),
            Event(1, "not json"u8.ToArray()),
            Event(2, "[1]"u8.ToArray()),
            Event(3, """{"paymentId":7}"""u8.ToArray()),
            Event(4, null),
        ], Ct);

        var report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal((1, 1), (report.Missing, report.Rejected));
        Assert.Equal([rejected.PaymentId.ToString()], report.RejectedSample);
        Assert.Equal((5, 4), (report.UnresolvedEvents, report.UnreadableEvents));

        // Marked as sorted out and the lost payment booked, but the payment of the event has no postings still: the mark
        // does not bring the money into the ledger.
        await db.ExecuteAsync("UPDATE rejected_events SET resolved_at = now()", Ct);
        await writer.WriteBatchAsync(0, [lost], Ct);
        report = await VerifyAsync();

        Assert.False(report.Ok);
        Assert.Equal((0, 0, 1, 0), (report.Missing, report.Rejected, report.ResolvedWithoutPostings, report.UnresolvedEvents));
        Assert.Equal([rejected.PaymentId.ToString()], report.ResolvedSample);

        await writer.WriteBatchAsync(0, [rejected], Ct);
        report = await VerifyAsync();

        Assert.True(report.Ok);
        Assert.Equal((2, 0), (report.Matched, report.ResolvedWithoutPostings));
    }

    [Fact]
    public async Task Ledger_Without_The_Table_Of_Rejected_Events_Is_Verified_All_The_Same()
    {
        // As on a database where only a version before the table has run.
        var (booked, lost) = (Payment(1), Payment(2));
        await CaptureAsync(booked, lost);
        await writer.WriteBatchAsync(0, [booked], Ct);
        await db.ExecuteAsync("ALTER TABLE rejected_events RENAME TO rejected_events_away", Ct);

        try
        {
            var report = await VerifyAsync();

            Assert.Equal((1, 1, 0), (report.Matched, report.Missing, report.UnresolvedEvents));
            Assert.Equal([lost.PaymentId.ToString()], report.MissingSample);
        }
        finally
        {
            await db.ExecuteAsync("ALTER TABLE rejected_events_away RENAME TO rejected_events", CancellationToken.None);
        }
    }

    [Fact]
    public async Task Counts_Are_Complete_When_The_Sample_Is_Not()
    {
        await CaptureAsync([.. Enumerable.Range(0, 25).Select(_ => Payment(1))]);

        var report = await VerifyAsync();

        Assert.Equal(25, report.Missing);
        Assert.Equal(20, report.MissingSample.Count);
    }

    private Task<LedgerVerificationReport> VerifyAsync() =>
        new LedgerVerification(payments, db.DataSource).RunAsync(TimeSpan.Zero, Ct);

    private static RejectedEvent Event(long offset, byte[]? payload) => new(Topics.PaymentsCaptured, 0, offset, 0, "a test", payload);

    private async Task CaptureAsync(params PaymentCaptured[] captured)
    {
        foreach (var payment in captured)
            await InsertAsync(payment, "captured");
    }

    private async Task InsertAsync(PaymentCaptured payment, string status)
    {
        await using var command = payments.CreateCommand("INSERT INTO payments (id, merchant_id, amount, fee, status) VALUES ($1, $2, $3, $4, $5)");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = payment.PaymentId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.MerchantId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.Amount });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.Fee });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = status });
        await command.ExecuteNonQueryAsync(Ct);
    }

    private async Task PaymentsAsync(string sql)
    {
        await using var command = payments.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Ct);
    }
}
