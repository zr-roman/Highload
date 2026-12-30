using Contracts;
using Ledger.Service.Ledger;
using Ledger.Service.Tests.Infrastructure;
using Npgsql;
using static Ledger.Service.Tests.Infrastructure.LedgerData;

namespace Ledger.Service.Tests.Ledger;

/// <summary>
/// What the API of the ledger answers, on books the writer made: a merchant's balance, the platform's fees, the
/// invariants, including missing and duplicate postings.
/// </summary>
[Collection("Postgres")]
public sealed class LedgerQueriesTests(PostgresFixture db) : IAsyncLifetime
{
    private readonly LedgerWriter writer = new(db.DataSource);
    private readonly LedgerQueries queries = new(db.DataSource);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Merchant_Balance_Is_The_Sum_Of_Its_Sub_Accounts()
    {
        await writer.WriteBatchAsync(0, [Payment(1, 100_000, 2_000), Payment(11, 70_000, 1_400)], Ct);
        await writer.WriteBatchAsync(3, [Payment(1, 50_000, 1_000)], Ct);
        await writer.WriteBatchAsync(7, [Payment(1, 10_000, 200), Payment(11, 30_000, 600)], Ct);

        // What GET /balances/merchants/{id} answers. The accounts of merchant 11 begin with "merchant:1" too:
        // the ids are compared whole.
        Assert.Equal(98_000L + 49_000 + 9_800, await queries.GetMerchantBalanceAsync(1, Ct));
        Assert.Equal(68_600L + 29_400, await queries.GetMerchantBalanceAsync(11, Ct));
    }

    [Fact]
    public async Task Merchant_Balance_Counts_Partitions_Beyond_The_Expected_Number()
    {
        // The topic has grown to 16 partitions, and the code still expects 8. The writer books to the partition a payment
        // came from.
        await writer.WriteBatchAsync(2, [Payment(42, 100_000, 2_000)], Ct);
        await writer.WriteBatchAsync(12, [Payment(42, 50_000, 1_000), Payment(77, 10_000, 200)], Ct);

        // Neighbours in the order of the ids: none of their money is merchant 42's.
        await writer.WriteBatchAsync(12, [Payment(4), Payment(41), Payment(43), Payment(420)], Ct);

        Assert.Equal(98_000L + 49_000, await queries.GetMerchantBalanceAsync(42, Ct));
        Assert.Equal(9_800L, await queries.GetMerchantBalanceAsync(77, Ct));    // nothing in the first 8: was 404
    }

    [Fact]
    public async Task Balance_Booked_Before_The_Sub_Accounts_Still_Counts()
    {
        // Before the sub-accounts a merchant had one account, merchant:{id}. The ledger is append-only: what was booked
        // to it stays there.
        await BookAsBeforeTheSubAccountsAsync(Payment(42, 100_000, 2_000), merchantAccount: "merchant:42", partition: 2);
        Assert.Equal(98_000L, await queries.GetMerchantBalanceAsync(42, Ct));

        await writer.WriteBatchAsync(2, [Payment(42, 50_000, 1_000)], Ct);
        Assert.Equal(98_000L + 49_000, await queries.GetMerchantBalanceAsync(42, Ct));
    }

    [Fact]
    public async Task Merchant_With_Nothing_Booked_Has_No_Balance()
    {
        await writer.WriteBatchAsync(0, [Payment(42)], Ct);

        // null rather than 0: the endpoint answers 404, the ledger does not know this merchant.
        Assert.Null(await queries.GetMerchantBalanceAsync(43, Ct));
    }

    [Fact]
    public async Task Platform_Fees_Are_The_Sum_Of_The_Fee_Sub_Accounts()
    {
        Assert.Equal(0L, await queries.GetPlatformFeesAsync(Ct));      // 0 rather than null on an empty ledger

        await writer.WriteBatchAsync(0, [Payment(1, 100_000, 2_000), Payment(2, 50_000, 1_000)], Ct);
        await writer.WriteBatchAsync(5, [Payment(3, 10_000, 200)], Ct);

        Assert.Equal(3_200L, await queries.GetPlatformFeesAsync(Ct));
    }

    [Fact]
    public async Task Books_The_Writer_Makes_Hold_The_Invariants()
    {
        Assert.Equal(new LedgerInvariants(0, 0, 0, 0, 0, 0, 0, 0, 0), await queries.CheckInvariantsAsync(Ct));

        var repeated = Payment(1);
        await writer.WriteBatchAsync(0, [Payment(1), repeated, Payment(2)], Ct);
        await writer.WriteBatchAsync(4, [Payment(1), Payment(3), Payment(3, 70_000, 1_400)], Ct);
        await writer.WriteBatchAsync(0, [repeated, Payment(2)], Ct);       // a redelivery, with a new payment after it

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 0, TotalBalance: 0, Payments: 7, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.True(invariants.Ok);
    }

    [Fact]
    public async Task Duplicate_Balanced_Postings_Are_Detected_When_Other_Checks_Pass()
    {
        var payment = Payment(42, 100_000, 2_000);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await db.ExecuteAsync($"INSERT INTO postings (payment_id, account_id, amount) SELECT payment_id, account_id, amount FROM postings WHERE payment_id = '{payment.PaymentId}'", Ct);
        await db.ExecuteAsync("UPDATE accounts SET balance = balance * 2", Ct);

        var result = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(0, 0, 0, 1, 1, 0, 0, 0, 0), result);
        Assert.False(result.Ok);
    }

    [Fact]
    public async Task Processed_Payment_With_No_Postings_Is_Detected()
    {
        var payment = Payment(42);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await db.ExecuteAsync($"DELETE FROM postings WHERE payment_id = '{payment.PaymentId}'", Ct);
        await db.ExecuteAsync("UPDATE accounts SET balance = 0", Ct);

        var result = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(0, 0, 0, 1, 1, 0, 0, 0, 0), result);
        Assert.False(result.Ok);
    }

    [Fact]
    public async Task Payment_Missing_One_Posting_Is_Detected()
    {
        var payment = Payment(42);
        await writer.WriteBatchAsync(0, [payment], Ct);
        await db.ExecuteAsync($"DELETE FROM postings WHERE payment_id = '{payment.PaymentId}' AND account_id = 'fee:p0'", Ct);

        var result = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(1, result.IncorrectPostingCounts);
        Assert.False(result.Ok);
    }

    [Fact]
    public async Task Posting_Filed_Under_Another_Payment_Is_Caught_By_The_Payment_Check_Alone()
    {
        var (first, second) = await BookTwoPaymentsAsync();

        // The fee posting of the first payment is filed under the second one. Every balance still matches its postings,
        // and the balances still sum to zero; only the sum of each payment's postings is off, for both payments.
        await db.ExecuteAsync(
            $"UPDATE postings SET payment_id = '{second.PaymentId}' WHERE payment_id = '{first.PaymentId}' AND account_id = 'fee:p0'",
            Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 2, MismatchedAccounts: 0, TotalBalance: 0, Payments: 2, IncorrectPostingCounts: 2, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Theory]
    [InlineData(1_000, 1_500)]      // the merchant pays for selling
    [InlineData(1_000, -500)]       // the platform pays the merchant
    [InlineData(-1_000, 0)]         // the payment runs backwards
    [InlineData(0, 0)]              // nothing was paid
    public async Task Posting_Of_The_Wrong_Sign_Is_Caught_By_The_Sign_Check_Alone(long amount, long fee)
    {
        // The consumer rejects such an event; here it goes past the consumer straight to the writer.
        await writer.WriteBatchAsync(0, [Payment(42), Payment(42, amount, fee)], Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 0, TotalBalance: 0, Payments: 2, IncorrectPostingCounts: 0, WrongSignPayments: 1, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Fact]
    public async Task Payment_Without_A_Fee_Or_With_Nothing_But_The_Fee_Has_The_Right_Signs()
    {
        await writer.WriteBatchAsync(0, [Payment(42, 1_000, 0), Payment(42, 1_000, 1_000)], Ct);

        Assert.True((await queries.CheckInvariantsAsync(Ct)).Ok);
    }

    [Fact]
    public async Task Rejected_Events_Are_Counted_Until_They_Are_Sorted_Out_And_Do_Not_Spoil_The_Books()
    {
        await writer.WriteBatchAsync(0, [Payment(42)], Ct);
        await writer.RejectAsync(
            [.. Enumerable.Range(0, 2).Select(offset => new RejectedEvent(Topics.PaymentsCaptured, 0, offset, 0, "amount is missing", [1]))], Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(2, invariants.RejectedEvents);
        Assert.True(invariants.Ok);

        await db.ExecuteAsync("UPDATE rejected_events SET resolved_at = now() WHERE kafka_offset = 0", Ct);
        Assert.Equal(1, (await queries.CheckInvariantsAsync(Ct)).RejectedEvents);
    }

    [Fact]
    public async Task Money_Moved_Between_Balances_Without_Postings_Is_Caught_By_The_Account_Check_Alone()
    {
        await BookTwoPaymentsAsync();

        // An extra fee taken from the merchant by an UPDATE of the balances, with no postings for it. The money only
        // moved, so the total is still zero, and the postings of the payments are untouched.
        await db.ExecuteAsync("""
            UPDATE accounts SET balance = balance + CASE id WHEN 'merchant:42:p0' THEN -1000 ELSE 1000 END
            WHERE id IN ('merchant:42:p0', 'fee:p0')
            """, Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 2, TotalBalance: 0, Payments: 2, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Fact]
    public async Task Postings_Of_An_Account_With_No_Row_Are_Caught()
    {
        await BookTwoPaymentsAsync();

        // postings has no foreign key to accounts, on purpose (schema.sql), so a posting may name an account that has no
        // row. The fees are in the journal but on no balance: the account check sees it, and the total is off as well.
        await db.ExecuteAsync("DELETE FROM accounts WHERE id = 'fee:p0'", Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 1, TotalBalance: -3_000, Payments: 2, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Fact]
    public async Task Payment_With_None_Of_Its_Accounts_Is_Caught_By_The_Account_Check_Alone()
    {
        await writer.WriteBatchAsync(0, [Payment(42)], Ct);
        await writer.WriteBatchAsync(1, [Payment(43)], Ct);

        // All three accounts of the second payment are gone. Together they summed to zero, so the total stays zero.
        await db.ExecuteAsync("DELETE FROM accounts WHERE id IN ('clearing:p1', 'merchant:43:p1', 'fee:p1')", Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 3, TotalBalance: 0, Payments: 2, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Fact]
    public async Task Postings_Of_A_Payment_Not_Marked_As_Processed_Are_Caught_By_That_Check_Alone()
    {
        var (_, second) = await BookTwoPaymentsAsync();

        // Three balanced postings, and the balances include them; only the mark that stops a second booking is missing.
        await db.ExecuteAsync($"DELETE FROM processed_payments WHERE payment_id = '{second.PaymentId}'", Ct);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 0, TotalBalance: 0, Payments: 1, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 1, UnknownAccounts: 0, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Theory]
    [InlineData("merchant:42:p0", "merchant:42:x0")]
    [InlineData("merchant:42:p0", "merchant:42:p")]
    [InlineData("merchant:42:p0", "merchant:42:p00")]
    [InlineData("merchant:42:p0", "merchant:042:p0")]
    [InlineData("merchant:42:p0", "merchant:42:p0 ")]
    [InlineData("merchant:42:p0", "seller:42:p0")]
    [InlineData("clearing:p0", "clearing:x0")]
    [InlineData("fee:p0", "fee:0")]
    public async Task Account_With_An_Unknown_Name_Is_Caught_By_That_Check_Alone(string account, string renamed)
    {
        await writer.WriteBatchAsync(0, [Payment(42)], Ct);
        await RenameAccountAsync(account, renamed);

        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal(new LedgerInvariants(UnbalancedPayments: 0, MismatchedAccounts: 0, TotalBalance: 0, Payments: 1, IncorrectPostingCounts: 0, WrongSignPayments: 0, UnprocessedPayments: 0, UnknownAccounts: 1, RejectedEvents: 0), invariants);
        Assert.False(invariants.Ok);
    }

    [Fact]
    public async Task Account_With_An_Unknown_Name_And_No_Row_Is_Counted_Too()
    {
        await writer.WriteBatchAsync(0, [Payment(42)], Ct);
        await db.ExecuteAsync("UPDATE postings SET account_id = 'merchant:42:x0' WHERE account_id = 'merchant:42:p0'", Ct);

        // The postings of x0 have no account, and the balance of p0 has no postings.
        var invariants = await queries.CheckInvariantsAsync(Ct);
        Assert.Equal((2, 1), (invariants.MismatchedAccounts, invariants.UnknownAccounts));
    }

    [Fact]
    public async Task Accounts_Before_The_Sub_Accounts_And_Of_Any_Partition_Are_Known()
    {
        await BookAsBeforeTheSubAccountsAsync(Payment(42), merchantAccount: "merchant:42", partition: 2);
        await writer.WriteBatchAsync(12, [Payment(42)], Ct);        // a topic that has grown

        Assert.True((await queries.CheckInvariantsAsync(Ct)).Ok);
    }

    private async Task RenameAccountAsync(string account, string renamed)
    {
        await db.ExecuteAsync($"UPDATE postings SET account_id = '{renamed}' WHERE account_id = '{account}'", Ct);
        await db.ExecuteAsync($"UPDATE accounts SET id = '{renamed}' WHERE id = '{account}'", Ct);
    }

    // Correct books of two payments, for the tests above to break.
    private async Task<(PaymentCaptured First, PaymentCaptured Second)> BookTwoPaymentsAsync()
    {
        var first = Payment(42, 100_000, 2_000);
        var second = Payment(42, 50_000, 1_000);
        await writer.WriteBatchAsync(0, [first, second], Ct);

        Assert.True((await queries.CheckInvariantsAsync(Ct)).Ok);
        return (first, second);
    }

    // One payment booked the way the writer did it before the sub-accounts: the merchant's posting to merchant:{id}.
    private async Task BookAsBeforeTheSubAccountsAsync(PaymentCaptured payment, string merchantAccount, int partition)
    {
        await using var command = db.DataSource.CreateCommand("""
            WITH processed AS (
                INSERT INTO processed_payments (payment_id) VALUES ($1)
            ), booked AS (
                INSERT INTO postings (payment_id, account_id, amount) VALUES ($1, $2, -$5), ($1, $3, $5 - $6), ($1, $4, $6)
            )
            INSERT INTO accounts (id, balance) VALUES ($2, -$5), ($3, $5 - $6), ($4, $6)
            """);
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = payment.PaymentId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = LedgerAccounts.Clearing(partition) });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = merchantAccount });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = LedgerAccounts.Fee(partition) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.Amount });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.Fee });
        await command.ExecuteNonQueryAsync(Ct);
    }
}
