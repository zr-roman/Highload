using Npgsql;

namespace Payments.Api.Payments;

// What only PaymentRecovery asks of the database: its queue, pending_payments.
public sealed partial class PaymentStore
{
    /// <summary>
    /// The oldest payments in progress, 'created' or 'authorized', from pending_payments, not all of them, and with
    /// them those 'voided' here first, whose void the bank has not confirmed yet. The status is checked on payments
    /// all the same: any other row of the queue whose payment is already final must not take a place in the batch.
    /// </summary>
    public async Task<IReadOnlyList<Payment>> FindStaleInProgressAsync(TimeSpan staleAfter, int batchSize, CancellationToken cancellationToken)
    {
        var sql = $"""
            SELECT {SelectPaymentColumns}
            FROM pending_payments q JOIN payments p ON p.id = q.id
            WHERE q.created_at < now() - $1
              AND (p.status IN ('created', 'authorized') OR (p.status = 'voided' AND q.bank_void_owed))
              AND NOT q.manual_review AND (q.retry_after IS NULL OR q.retry_after <= now())
            ORDER BY q.created_at LIMIT $2
            """;
        await using var command = dataSource.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { TypedValue = staleAfter });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize });

        List<Payment> res = [];

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
            res.Add(ConstructPayment(reader));

        return res;
    }

    /// <summary>Defer a payment-specific failure; leave its payment status and bank hold unchanged.</summary>
    public async Task<bool> DeferRecoveryAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            UPDATE pending_payments
            SET recovery_attempts = recovery_attempts + 1,
                manual_review = recovery_attempts + 1 >= 5,
                retry_after = now() + make_interval(secs => LEAST(30 * power(2, LEAST(recovery_attempts, 7)), 3600)::double precision)
            WHERE id = $1 AND NOT manual_review
            RETURNING manual_review
            """);
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// The bank gave no answer about this payment: ask again after a pause of half its age, from 30 seconds to 5
    /// minutes, so an old one does not keep the head of the queue. Unlike <see cref="DeferRecoveryAsync"/>, never leads
    /// to manual review: PaymentsStuckInCreated tells of a payment that waits too long.
    /// </summary>
    public async Task PostponeLookupAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            UPDATE pending_payments
            SET retry_after = now() + LEAST(GREATEST((now() - created_at) / 2, interval '30 seconds'), interval '5 minutes')
            WHERE id = $1
            """);
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<long> CountRecoveryManualReviewAsync(CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("SELECT count(*) FROM pending_payments WHERE manual_review");
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// When the oldest payment in progress of each status was written, null if there is none: for the metric of how
    /// long payments wait. One pass over pending_payments, which holds only the payments in progress.
    /// </summary>
    public async Task<(DateTimeOffset? Created, DateTimeOffset? Authorized)> FindOldestInProgressAsync(CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            SELECT min(q.created_at) FILTER (WHERE p.status = 'created'),
                   min(q.created_at) FILTER (WHERE p.status = 'authorized')
            FROM pending_payments q JOIN payments p ON p.id = q.id
            """);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        return (reader.IsDBNull(0) ? null : reader.GetFieldValue<DateTimeOffset>(0),
                reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1));
    }
}
