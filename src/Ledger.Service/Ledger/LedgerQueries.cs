using Npgsql;

namespace Ledger.Service.Ledger;

/// <param name="WrongSignPayments">
/// Payments with a posting of the wrong sign: clearing not below zero, the merchant or the fee below it. A fee above the
/// amount does that, and the postings still sum to zero. Holds while there are no refunds: they reverse the signs.
/// </param>
/// <param name="UnprocessedPayments">
/// Payments with postings but without a row in processed_payments: a redelivered event would be booked once more.
/// </param>
/// <param name="UnknownAccounts">
/// Accounts whose id <see cref="LedgerAccounts"/> would not build, with a balance or with postings. The money is booked,
/// but the balance of the merchant may not include it, and no other check here notices.
/// </param>
/// <param name="RejectedEvents">Events the ledger refused to book and nobody has sorted out yet.</param>
public sealed record LedgerInvariants(
    long UnbalancedPayments, long MismatchedAccounts, long TotalBalance, long Payments, long IncorrectPostingCounts,
    long WrongSignPayments, long UnprocessedPayments, long UnknownAccounts, long RejectedEvents)
{
    /// <summary>
    /// Money neither appeared nor disappeared. RejectedEvents is not a part of it: this is about what is booked, and the
    /// books are right without the events that were kept out of them.
    /// </summary>
    public bool Ok => UnbalancedPayments == 0 && MismatchedAccounts == 0 && TotalBalance == 0 && IncorrectPostingCounts == 0
        && WrongSignPayments == 0 && UnprocessedPayments == 0 && UnknownAccounts == 0;
}

public sealed class LedgerQueries(NpgsqlDataSource dataSource)
{
    /// <summary>What the ledger owes a merchant: the sum of all its accounts; null if it has none.</summary>
    /// <remarks>
    /// COLLATE "C" compares bytes, so the range means the same whatever the collation of the database, and it is the
    /// collation of accounts_id_bytes_idx. A range and not LIKE: with the pattern in a parameter, a generic plan cannot
    /// use the index.
    /// </remarks>
    public async Task<long?> GetMerchantBalanceAsync(long merchantId, CancellationToken cancellationToken)
    {
        var (from, to) = LedgerAccounts.MerchantSubAccounts(merchantId);

        await using var command = dataSource.CreateCommand("""
            SELECT sum(balance)::bigint FROM accounts
            WHERE id = $1 OR (id COLLATE "C" >= $2 AND id COLLATE "C" < $3)
            """);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = LedgerAccounts.MerchantBeforeSubAccounts(merchantId) });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = from });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = to });
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is long balance ? balance : null;
    }

    /// <summary>Platform income: the sum of the fee sub-accounts of all partitions.</summary>
    public async Task<long> GetPlatformFeesAsync(CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            "SELECT coalesce(sum(balance), 0)::bigint FROM accounts WHERE id LIKE 'fee:%'");
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// The checks use one statement and see one snapshot,
    /// so the checks agree with each other even while batches are being written.
    /// The statement reads every posting, so it gets slower as the ledger grows.
    /// Both comparisons are FULL JOINs: a LEFT JOIN from accounts does not see the postings of an account that has no row,
    /// and one from processed_payments does not see the postings of a payment that was never marked as processed.
    /// The names are checked once for each account and not for each posting: on 6 million postings the regular expression
    /// took the check from 8 s to 28-30 s, and on the 10 thousand accounts it is not noticeable.
    /// </summary>
    public async Task<LedgerInvariants> CheckInvariantsAsync(CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The connection string's 10 s limit is meant for the consumer's batch writes; a full check of millions
        // of postings needs more. SET LOCAL ends with the transaction, so the pooled connection keeps its 10 s.
        await using (var timeout = new NpgsqlCommand("SET LOCAL statement_timeout = '2min'", connection, transaction))
            await timeout.ExecuteNonQueryAsync(cancellationToken);

        await using var command = new NpgsqlCommand($"""
            WITH per_payment AS MATERIALIZED (
                SELECT payment_id, count(*) AS posting_count, sum(amount) AS total,
                       bool_or(CASE WHEN account_id LIKE 'clearing:%' THEN amount >= 0 ELSE amount < 0 END) AS wrong_sign
                FROM postings GROUP BY payment_id
            ), payments AS (
                SELECT count(processed.payment_id) AS processed_count,
                       count(*) FILTER (WHERE processed.payment_id IS NOT NULL
                                          AND coalesce(payment.posting_count, 0) <> 3) AS incorrect_posting_counts,
                       count(*) FILTER (WHERE processed.payment_id IS NULL) AS unprocessed_count
                FROM processed_payments AS processed
                FULL JOIN per_payment AS payment ON payment.payment_id = processed.payment_id
            ), account_checks AS (
                SELECT count(*) FILTER (WHERE a.balance IS DISTINCT FROM coalesce(p.total, 0)) AS mismatched_count,
                       count(*) FILTER (WHERE coalesce(a.id, p.account_id) !~ '{LedgerAccounts.KnownFormat}') AS unknown_count
                FROM accounts AS a
                FULL JOIN (SELECT account_id, sum(amount) AS total FROM postings GROUP BY account_id) AS p
                       ON p.account_id = a.id
            )
            SELECT
                (SELECT count(*) FROM per_payment WHERE total <> 0),
                mismatched_count,
                (SELECT coalesce(sum(balance), 0)::bigint FROM accounts),
                processed_count,
                incorrect_posting_counts,
                (SELECT count(*) FROM per_payment WHERE wrong_sign),
                unprocessed_count,
                unknown_count,
                (SELECT count(*) FROM rejected_events WHERE resolved_at IS NULL)
            FROM payments CROSS JOIN account_checks
            """, connection, transaction);

        // The client has a limit of its own: Npgsql gives up after CommandTimeout, 30 s by default, whatever
        // statement_timeout says. A little over the 2 min above, so that the server's limit is the one that acts.
        command.CommandTimeout = 130;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        // Nothing to commit: the transaction only scopes SET LOCAL and is rolled back when disposed.
        return new LedgerInvariants(
            reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4),
            reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7), reader.GetInt64(8));
    }
}
