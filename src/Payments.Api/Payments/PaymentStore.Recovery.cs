using Npgsql;

namespace Payments.Api.Payments;

// What only PaymentRecovery asks of the database: its queue, pending_payments.
public sealed partial class PaymentStore
{
    /// <summary>
    /// The oldest payments of one queue of recovery, from pending_payments, not all of them. Each queue has a batch of
    /// its own: payments that wait for the antifraud, or for a decision of the bank, however many, take no place from the voids.
    /// The status is checked on payments all the same: a row of pending_payments whose payment is already final, and
    /// owes no void, must not take a place in the batch.
    /// </summary>
    public async Task<IReadOnlyList<Payment>> FindStaleInProgressAsync(
        RecoveryDependency queue, TimeSpan staleAfter, int batchSize, CancellationToken cancellationToken)
    {
        var waiting = queue switch
        {
            RecoveryDependency.Bank => "p.status = 'created'",
            RecoveryDependency.BankVoid => "p.status = 'voided' AND q.bank_void_owed",
            RecoveryDependency.Antifraud => "p.status = 'authorized'",
            _ => throw new ArgumentOutOfRangeException(nameof(queue), queue, null),
        };
        var sql = $"""
            SELECT {SelectPaymentColumns}
            FROM pending_payments q JOIN payments p ON p.id = q.id
            WHERE q.created_at < now() - $1
              AND {waiting}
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

    /// <summary>
    /// Defer a payment-specific failure; leave its payment status and bank hold unchanged. A payment that is already put
    /// off is left alone: for a moment there can be two leaders of recovery (AdvisoryLeaderLock), and when both fail on the
    /// same payment, that is one attempt, not two. True if the payment now waits for manual review.
    /// </summary>
    public async Task<bool> DeferRecoveryAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            UPDATE pending_payments
            SET recovery_attempts = recovery_attempts + 1,
                manual_review = recovery_attempts + 1 >= 5,
                retry_after = now() + make_interval(secs => LEAST(30 * power(2, LEAST(recovery_attempts, 7)), 3600)::double precision)
            WHERE id = $1 AND NOT manual_review AND (retry_after IS NULL OR retry_after <= now())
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

    /// <summary>
    /// The antifraud gave no decision on this payment: check it again in 30 seconds, so that such payments do not keep
    /// the whole batch. Shorter than the pause of <see cref="PostponeLookupAsync"/>: after an outage the payments are
    /// old, and half of their age would keep them waiting for minutes with the antifraud back. Never leads to manual
    /// review either: PaymentsStuckInAuthorized tells of a payment that waits too long.
    /// </summary>
    public Task PostponeCheckAsync(Guid id, CancellationToken cancellationToken) => PostponeAsync(id, cancellationToken);

    /// <summary>
    /// The void was refused by an open circuit, not by the bank: send it again in 30 seconds. Not counted as an attempt,
    /// unlike a void the bank left without an answer (<see cref="DeferRecoveryAsync"/>): five refusals of our own breaker
    /// would send a payment to manual review that the bank was never asked about. PaymentsVoidOwed tells of a void that
    /// waits too long.
    /// </summary>
    public Task PostponeVoidAsync(Guid id, CancellationToken cancellationToken) => PostponeAsync(id, cancellationToken);

    private async Task PostponeAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            "UPDATE pending_payments SET retry_after = now() + interval '30 seconds' WHERE id = $1");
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
    /// long payments wait. And the same for the payments whose void the bank has not confirmed, without those in manual
    /// review: recovery no longer sends their voids, and PaymentsRecoveryManualReview tells of them. One pass over
    /// pending_payments, which holds only the payments recovery has something to do for.
    /// </summary>
    public async Task<(DateTimeOffset? Created, DateTimeOffset? Authorized, DateTimeOffset? VoidOwed)> FindOldestInProgressAsync(
        CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            SELECT min(q.created_at) FILTER (WHERE p.status = 'created'),
                   min(q.created_at) FILTER (WHERE p.status = 'authorized'),
                   min(q.created_at) FILTER (WHERE p.status = 'voided' AND q.bank_void_owed AND NOT q.manual_review)
            FROM pending_payments q JOIN payments p ON p.id = q.id
            """);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        return (reader.IsDBNull(0) ? null : reader.GetFieldValue<DateTimeOffset>(0),
                reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1),
                reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2));
    }
}
