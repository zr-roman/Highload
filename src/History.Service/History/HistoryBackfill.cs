using System.Data;
using Npgsql;

namespace History.Service.History;

/// <summary>Copies the final payments visible in one PostgreSQL snapshot into the history.</summary>
public sealed class HistoryBackfill(NpgsqlDataSource postgres, HistoryStore history)
{
    public const int BatchSize = 500;

    public async Task<long> RunAsync(CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        Guid? after = null;
        long count = 0;

        while (true)
        {
            // The first batch also includes UUID zero. Later batches start strictly after the last ID.
            var predicate = after.HasValue ? "AND id > $1" : "";

            await using var command = new NpgsqlCommand($"""
                SELECT id, merchant_id, amount, fee, currency, status, created_at, updated_at
                FROM payments
                WHERE status IN ('captured', 'declined', 'voided') {predicate}
                ORDER BY id
                LIMIT {BatchSize}
                """, connection, transaction);

            if (after is { } id)
                command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });

            var batch = new List<PaymentDocument>(BatchSize);

            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    batch.Add(new PaymentDocument(
                        reader.GetGuid(0), reader.GetInt64(1), reader.GetInt64(2),
                        reader.IsDBNull(3) ? null : reader.GetInt64(3),
                        reader.GetString(4), reader.GetString(5),
                        reader.GetFieldValue<DateTimeOffset>(6), reader.GetFieldValue<DateTimeOffset>(7)));
                }
            }

            if (batch.Count == 0)
                break;

            await history.WriteAsync(batch, cancellationToken);
            count += batch.Count;
            after = batch[^1].PaymentId;
            Console.WriteLine($"History backfill: {count} payments processed.");
        }

        await transaction.CommitAsync(cancellationToken);
        return count;
    }
}
