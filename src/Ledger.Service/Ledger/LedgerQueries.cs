using Npgsql;

namespace Ledger.Service.Ledger;

public sealed record LedgerInvariants(long UnbalancedPayments, long MismatchedAccounts, long TotalBalance, long Payments, long IncorrectPostingCounts)
{
    /// <summary>Money neither appeared nor disappeared.</summary>
    public bool Ok => UnbalancedPayments == 0 && MismatchedAccounts == 0 && TotalBalance == 0 && IncorrectPostingCounts == 0;
}

public sealed class LedgerQueries(NpgsqlDataSource dataSource)
{
    /// <summary>The sum of the balances of these accounts; null if none of them exists.</summary>
    public async Task<long?> GetBalanceAsync(string[] accountIds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("SELECT sum(balance)::bigint FROM accounts WHERE id = ANY($1)");
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = accountIds });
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
    /// </summary>
    public async Task<LedgerInvariants> CheckInvariantsAsync(CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The connection string's 10 s limit is meant for the consumer's batch writes; a full check of millions
        // of postings needs more. SET LOCAL ends with the transaction, so the pooled connection keeps its 10 s.
        await using (var timeout = new NpgsqlCommand("SET LOCAL statement_timeout = '2min'", connection, transaction))
            await timeout.ExecuteNonQueryAsync(cancellationToken);

        await using var command = new NpgsqlCommand("""
            WITH per_payment AS MATERIALIZED (
                SELECT payment_id, count(*) AS posting_count, sum(amount) AS total
                FROM postings GROUP BY payment_id
            )
            SELECT
                (SELECT count(*) FROM per_payment WHERE total <> 0),
                (SELECT count(*)
                 FROM accounts AS a
                 LEFT JOIN (SELECT account_id, sum(amount) AS total FROM postings GROUP BY account_id) AS p
                        ON p.account_id = a.id
                 WHERE a.balance <> coalesce(p.total, 0)),
                (SELECT coalesce(sum(balance), 0)::bigint FROM accounts),
                (SELECT count(*) FROM processed_payments),
                (SELECT count(*) FROM processed_payments AS processed
                 LEFT JOIN per_payment AS payment ON payment.payment_id = processed.payment_id
                 WHERE coalesce(payment.posting_count, 0) <> 3)
            """, connection, transaction);

        // The client has a limit of its own: Npgsql gives up after CommandTimeout, 30 s by default, whatever
        // statement_timeout says. A little over the 2 min above, so that the server's limit is the one that acts.
        command.CommandTimeout = 130;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        // Nothing to commit: the transaction only scopes SET LOCAL and is rolled back when disposed.
        return new LedgerInvariants(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4));
    }
}
