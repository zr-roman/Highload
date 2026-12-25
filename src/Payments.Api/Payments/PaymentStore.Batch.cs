using Npgsql;

namespace Payments.Api.Payments;

public sealed partial class PaymentStore
{
    /// <summary>
    /// <see cref="TryInsertAsync"/> for many payments in one statement: one round trip and one commit. Returns the ids
    /// it has written; the others met a payment with their (merchant_id, idempotency_key), in the table or earlier in the
    /// same batch. A failure writes none of them.
    /// </summary>
    /// <remarks>
    /// ORDER BY the unique key: an insert waits for the uncommitted one of another instance with the same key, and two
    /// batches that take their common keys in a different order would wait for each other. In the statement and not here:
    /// without it the order of the rows of unnest is a habit of Postgres, not a promise.
    /// </remarks>
    public async Task<IReadOnlySet<Guid>> InsertBatchAsync(IReadOnlyCollection<Payment> batch, CancellationToken cancellationToken)
    {
        var rows = batch.ToArray();
        await using var command = dataSource.CreateCommand("""
            WITH payment AS (
                INSERT INTO payments (id, merchant_id, idempotency_key, request_hash, amount, currency, status)
                SELECT id, merchant_id, idempotency_key, request_hash, amount, currency, 'created'
                FROM unnest($1, $2, $3, $4, $5, $6) AS p (id, merchant_id, idempotency_key, request_hash, amount, currency)
                ORDER BY merchant_id, idempotency_key
                ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
                RETURNING id, created_at
            ),
            pending AS (
                INSERT INTO pending_payments (id, created_at)
                SELECT id, created_at FROM payment
            )
            SELECT id FROM payment
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = Array.ConvertAll(rows, static p => p.Id) });
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = Array.ConvertAll(rows, static p => p.MerchantId) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.IdempotencyKey) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.RequestHash) });
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = Array.ConvertAll(rows, static p => p.Amount) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.Currency) });

        var inserted = new HashSet<Guid>(rows.Length);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            inserted.Add(reader.GetGuid(0));

        return inserted;
    }
}
