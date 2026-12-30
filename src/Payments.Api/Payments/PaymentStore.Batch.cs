using Contracts;
using Npgsql;

namespace Payments.Api.Payments;

public sealed partial class PaymentStore
{
    /// <summary>
    /// <see cref="TryInsertAsync"/> for many payments in one statement: one round trip and one commit. Returns the
    /// created_at of those it has written, by id; the others met a payment with their (merchant_id, idempotency_key), in
    /// the table or earlier in the same batch. A failure writes none of them.
    /// </summary>
    /// <remarks>
    /// ORDER BY the unique key: an insert waits for the uncommitted one of another instance with the same key, and two
    /// batches that take their common keys in a different order would wait for each other. In the statement and not here:
    /// without it the order of the rows of unnest is a habit of Postgres, not a promise.
    /// </remarks>
    public async Task<IReadOnlyDictionary<Guid, DateTimeOffset>> InsertBatchAsync(
        IReadOnlyCollection<Payment> batch, CancellationToken cancellationToken)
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
            SELECT id, created_at FROM payment
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = Array.ConvertAll(rows, static p => p.Id) });
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = Array.ConvertAll(rows, static p => p.MerchantId) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.IdempotencyKey) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.RequestHash) });
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = Array.ConvertAll(rows, static p => p.Amount) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static p => p.Currency) });

        var written = new Dictionary<Guid, DateTimeOffset>(rows.Length);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            written.Add(reader.GetGuid(0), reader.GetFieldValue<DateTimeOffset>(1));

        return written;
    }

    /// <summary>
    /// <see cref="MarkAuthorizedAsync"/> for many payments in one statement: one round trip and one commit. Returns the ids
    /// it has written. The others are no longer 'created', or another transaction holds their rows: which of the two, only
    /// the statement for one payment tells, it waits. A failure writes none of them.
    /// </summary>
    /// <remarks>
    /// SKIP LOCKED: a batch that waited for one row would keep the payments of all its requests waiting, and two that hold
    /// what the other wants would wait for good. NO KEY, the lock the UPDATE itself takes.
    /// </remarks>
    public async Task<IReadOnlySet<Guid>> MarkAuthorizedBatchAsync(IReadOnlyCollection<Guid> batch, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            WITH due AS (
                SELECT id FROM payments
                WHERE id = ANY($1) AND status = 'created'
                FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE payments p
            SET status = 'authorized', updated_at = now()
            FROM due
            WHERE p.id = due.id
            RETURNING p.id{(asyncAuthorizedCommit ? ", set_config('synchronous_commit', 'off', true)" : "")}
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = batch.ToArray() });

        return await ReadIdsAsync(command, cancellationToken);
    }

    /// <summary>
    /// <see cref="MarkCapturedAsync"/> for many payments in one statement: every status with its event and out of
    /// pending_payments, or none of them. Returns the ids it has written; of the others, as
    /// <see cref="MarkAuthorizedBatchAsync"/>.
    /// </summary>
    public async Task<IReadOnlySet<Guid>> MarkCapturedBatchAsync(IReadOnlyCollection<Capture> batch, CancellationToken cancellationToken)
    {
        var rows = batch.ToArray();
        await using var command = dataSource.CreateCommand($"""
            WITH due AS (
                SELECT p.id, b.fee, b.message_key, b.traceparent
                FROM unnest($1, $2, $3, $5) AS b (id, fee, message_key, traceparent) JOIN payments p ON p.id = b.id
                WHERE p.status = 'authorized'
                FOR NO KEY UPDATE OF p SKIP LOCKED
            ),
            captured AS (
                UPDATE payments p
                SET status = 'captured', fee = due.fee, updated_at = now()
                FROM due
                WHERE p.id = due.id
                RETURNING {FinalPaymentColumns}, due.message_key, due.traceparent
            ),
            settled AS (
                DELETE FROM pending_payments WHERE id IN (SELECT id FROM captured)
            ),
            events AS (
                INSERT INTO outbox (topic, message_key, payload, traceparent)
                SELECT $4, message_key, {CapturedPayload}, traceparent FROM captured
            )
            SELECT id FROM captured
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = Array.ConvertAll(rows, static c => c.PaymentId) });
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = Array.ConvertAll(rows, static c => c.Fee) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = Array.ConvertAll(rows, static c => c.MessageKey) });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Topics.PaymentsCaptured });
        command.Parameters.Add(new NpgsqlParameter<string?[]> { TypedValue = Array.ConvertAll(rows, c => traceEvents ? c.TraceParent : null) });

        return await ReadIdsAsync(command, cancellationToken);
    }

    private static async Task<IReadOnlySet<Guid>> ReadIdsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var ids = new HashSet<Guid>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            ids.Add(reader.GetGuid(0));

        return ids;
    }
}
