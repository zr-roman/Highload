using Npgsql;

namespace Matrix;

/// <summary>
/// How long the captured payments of a repeat took to reach the ledger, in milliseconds: from the transaction that moved
/// a payment to 'captured' to the one that wrote its postings. In between are the outbox, the relay with its pause, Kafka
/// and the batch of the ledger. Both times are now() of the one Postgres of the stand. ledger.payment.delay is the same
/// by partition, up to the end of the ledger's statement, but only the dashboard has it.
/// </summary>
public sealed record LedgerDelay(double P50, double P99)
{
    /// <summary>Of the payments made from <paramref name="from"/> to <paramref name="to"/>, once the ledger has caught up.</summary>
    public static async Task<LedgerDelay?> ReadAsync(
        NpgsqlDataSource payments, NpgsqlDataSource ledger, DateTimeOffset from, DateTimeOffset to, CancellationToken ct)
    {
        var captured = await ReadTimesAsync(payments,
            "SELECT id, updated_at FROM payments WHERE created_at >= $1 AND created_at < $2 AND status = 'captured'", [from, to], ct);
        // The posting of the merchant alone: a payment has three, all of one statement.
        var written = await ReadTimesAsync(ledger,
            "SELECT payment_id, created_at FROM postings WHERE created_at >= $1 AND account_id LIKE 'merchant:%'", [from], ct);

        return Of(captured, written);
    }

    /// <summary>
    /// By nearest rank: a delay some payment had. A payment the ledger does not have is left out, there is nothing to
    /// measure: a lag that has not gone shows it. Null if none is left.
    /// </summary>
    public static LedgerDelay? Of(IReadOnlyDictionary<Guid, DateTime> captured, IReadOnlyDictionary<Guid, DateTime> written)
    {
        var delays = captured
            .Where(payment => written.ContainsKey(payment.Key))
            .Select(payment => (written[payment.Key] - payment.Value).TotalMilliseconds)
            .Order()
            .ToList();

        return delays.Count > 0 ? new LedgerDelay(Percentile(0.50), Percentile(0.99)) : null;

        double Percentile(double share) => delays[(int)Math.Ceiling(share * delays.Count) - 1];
    }

    private static async Task<Dictionary<Guid, DateTime>> ReadTimesAsync(
        NpgsqlDataSource database, string sql, IReadOnlyList<DateTimeOffset> times, CancellationToken ct)
    {
        await using var connection = await database.OpenConnectionAsync(ct);
        // A scan of the whole table, longer than the statement_timeout of the services allows on a big one.
        await using (var unlimited = new NpgsqlCommand("SET statement_timeout = 0", connection))
            await unlimited.ExecuteNonQueryAsync(ct);

        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        foreach (var time in times)
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = time.UtcDateTime });

        var read = new Dictionary<Guid, DateTime>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            read[reader.GetGuid(0)] = reader.GetDateTime(1);

        return read;
    }
}
