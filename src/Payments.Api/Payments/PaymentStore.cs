using System.Text.Json;
using Contracts;
using Microsoft.Extensions.Options;
using Npgsql;
using Platform;

namespace Payments.Api.Payments;

/// <summary>
/// All SQL of the payments database. Every method is a single statement: one round trip and one implicit
/// transaction, so no transaction ever stays open between calls.
/// </summary>
/// <param name="options">Without them every statement waits for the disk, and the events carry their traces.</param>
public sealed partial class PaymentStore(NpgsqlDataSource dataSource, IOptions<PaymentStoreOptions>? options = null)
{
    private readonly bool asyncAuthorizedCommit = options?.Value.AsyncAuthorizedCommit ?? false;
    private readonly bool traceEvents = options?.Value.TraceEvents ?? true;

    private const string SelectColumns = "id, merchant_id, idempotency_key, request_hash, amount, currency, fee, status, created_at";

    // The same columns of payments joined to pending_payments, which has an id and a created_at of its own.
    private static readonly string SelectPaymentColumns = OfPayments(SelectColumns);

    // What a final transition returns of the row it wrote: the columns of its event.
    private const string FinalColumns = "id, merchant_id, amount, fee, currency, status, created_at, updated_at";

    private static readonly string FinalPaymentColumns = OfPayments(FinalColumns);

    // The events of the final statuses (Contracts), built by the statement from the row it has just written, not by
    // the caller: amount, created_at and the time of the final status are then exactly what the database holds, and
    // the history of payments made from the events matches the list from payments to the microsecond. A caller's
    // clock would not: created_at is now() of the insert, and DateTimeOffset.UtcNow differs from it.
    // The names are those of ContractsJson (camelCase); PaymentStoreTests read the payloads back with it.
    private const string CapturedPayload = """
        json_build_object(
            'paymentId', id, 'merchantId', merchant_id, 'amount', amount, 'fee', fee, 'currency', currency,
            'capturedAt', updated_at, 'createdAt', created_at)::text
        """;

    private const string FinalizedPayload = """
        json_build_object(
            'paymentId', id, 'merchantId', merchant_id, 'amount', amount, 'currency', currency,
            'status', status, 'createdAt', created_at, 'finalizedAt', updated_at)::text
        """;

    /// <summary>
    /// Returns the created_at of the new row, null when a payment with the same (merchant_id, idempotency_key) already
    /// exists: the unique constraint, not a SELECT before the INSERT, decides who was first.
    /// The time is the database's, and the caller goes on with it: the answer to the client and the window of the
    /// antifraud are then the same now as when the row is read later.
    /// A new payment also gets its row in pending_payments, in the same statement: recovery finds it there.
    /// </summary>
    public async Task<DateTimeOffset?> TryInsertAsync(Payment payment, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            WITH payment AS (
                INSERT INTO payments (id, merchant_id, idempotency_key, request_hash, amount, currency, status)
                VALUES ($1, $2, $3, $4, $5, $6, 'created')
                ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
                RETURNING id, created_at
            )
            INSERT INTO pending_payments (id, created_at)
            SELECT id, created_at FROM payment
            RETURNING created_at
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = payment.Id });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.MerchantId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = payment.IdempotencyKey });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = payment.RequestHash });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = payment.Amount });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = payment.Currency });

        // Npgsql reads a timestamptz as a DateTime in UTC.
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime createdAt ? new DateTimeOffset(createdAt) : null;
    }

    /// <summary>
    /// The bank approved: the money is held, the antifraud has not decided yet. Written on every approval, even when
    /// the decision comes right after it: every transition then has exactly one source status, and the row always shows
    /// where the saga stopped. 'authorized' is not final, so the payment stays in pending_payments: if the process
    /// dies before the decision, recovery finds the payment there and goes on from the antifraud, without asking the
    /// bank again.
    /// </summary>
    /// <remarks>
    /// The one status that may be lost, if <see cref="PaymentStoreOptions.AsyncAuthorizedCommit"/> allows it. Lost alone:
    /// the statuses after it wait for the disk, and the WAL goes there in order, so what they rest on is there as well.
    /// set_config with true is SET LOCAL: it holds until the end of the transaction, which is this statement, and the next
    /// one to use the connection waits for the disk again.
    /// </remarks>
    public async Task<bool> MarkAuthorizedAsync(Guid paymentId, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            UPDATE payments
            SET status = 'authorized', updated_at = now()
            WHERE id = $1 AND status = 'created'
            {(asyncAuthorizedCommit ? "RETURNING set_config('synchronous_commit', 'off', true)" : "")}
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = paymentId });

        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>
    /// The status change and the outbox row are written by one statement: they commit together,
    /// and the outbox row appears only if the payment really moved to 'captured'. One row, PaymentCaptured, for the
    /// ledger and the history alike. The same statement takes
    /// the payment out of pending_payments: captured is final. Of the statuses only 'authorized' is not final and
    /// keeps the payment in the queue, for recovery to finish the saga.
    /// Only from 'authorized': a payment is captured after the antifraud allowed it, or it failed open, never straight
    /// after the bank.
    /// The message key decides the partition, and so the Ledger consumer (Topics.PaymentsCapturedKey).
    /// </summary>
    /// <returns>The event as it went to the outbox; null if the payment had moved on and nothing was written.</returns>
    public async Task<PaymentCaptured?> MarkCapturedAsync(Guid paymentId, long fee, string messageKey, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            WITH captured AS (
                UPDATE payments
                SET status = 'captured', fee = $2, updated_at = now()
                WHERE id = $1 AND status = 'authorized'
                RETURNING {FinalColumns}
            ),
            settled AS (
                DELETE FROM pending_payments WHERE id IN (SELECT id FROM captured)
            )
            INSERT INTO outbox (topic, message_key, payload, traceparent)
            SELECT $3, $4, {CapturedPayload}, $5 FROM captured
            RETURNING payload
            """);

        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = paymentId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = fee });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Topics.PaymentsCaptured });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = messageKey });
        command.Parameters.Add(TraceParent());

        return await command.ExecuteScalarAsync(cancellationToken) is string payload
            ? JsonSerializer.Deserialize(payload, ContractsJson.Default.PaymentCaptured)
            : null;
    }

    /// <summary>
    /// The bank declined: a final status, so the payment leaves pending_payments in the same statement, as on capture,
    /// and its PaymentFinalized goes to the outbox with it. No PaymentCaptured: no money moved.
    /// </summary>
    public async Task<bool> MarkDeclinedAsync(Guid paymentId, string messageKey, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            WITH declined AS (
                UPDATE payments
                SET status = 'declined', updated_at = now()
                WHERE id = $1 AND status = 'created'
                RETURNING {FinalColumns}
            ),
            settled AS (
                DELETE FROM pending_payments WHERE id IN (SELECT id FROM declined)
            )
            INSERT INTO outbox (topic, message_key, payload, traceparent)
            SELECT $2, $3, {FinalizedPayload}, $4 FROM declined
            """);

        AddFinalizedParameters(command, paymentId, messageKey);

        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>
    /// The authorization is voided at the bank: the hold is gone, no money moves. A final status, so the payment leaves
    /// pending_payments in the same statement, as on capture and decline, and its PaymentFinalized goes to the outbox
    /// with it. No PaymentCaptured: the ledger hears only of captured payments, so a voided one never reached it, and
    /// there is nothing to undo there.
    /// For a void the bank has reported itself (AcquirerOutcome.Voided). One we still have to ask for is written before
    /// the bank hears of it, with the debt: <see cref="MarkDeniedAsync"/>, <see cref="MarkReversedAsync"/>.
    /// From 'authorized' too: a voided authorization holds no money, whatever the row says.
    /// </summary>
    public async Task<bool> MarkVoidedAsync(Guid paymentId, string messageKey, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            WITH voided AS (
                UPDATE payments
                SET status = 'voided', updated_at = now()
                WHERE id = $1 AND status IN ('created', 'authorized')
                RETURNING {FinalColumns}
            ),
            settled AS (
                DELETE FROM pending_payments WHERE id IN (SELECT id FROM voided)
            )
            INSERT INTO outbox (topic, message_key, payload, traceparent)
            SELECT $2, $3, {FinalizedPayload}, $4 FROM voided
            """);

        AddFinalizedParameters(command, paymentId, messageKey);

        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>
    /// Recovery gives up on an authorization the bank knows nothing of (timeout reversal): the payment is 'voided' now,
    /// and the void at the bank is owed. The status, the event and the debt are written by one statement, so no crash
    /// leaves a voided payment without a void to send. The row of pending_payments stays, marked: recovery sends the
    /// void and only then takes it out (<see cref="SettleVoidAsync"/>).
    /// Only from 'created', as <see cref="MarkAuthorizedAsync"/>: of the two, one wins. If the request has authorized
    /// the payment meanwhile, this one changes nothing, and no void goes to the bank.
    /// The attempts start from zero: those before were lookups that failed, not voids.
    /// </summary>
    public Task<bool> MarkReversedAsync(Guid paymentId, string messageKey, CancellationToken cancellationToken) =>
        MarkVoidOwedAsync(paymentId, "'created'", messageKey, cancellationToken);

    /// <summary>
    /// The antifraud denied: the payment is 'voided' now, and the void at the bank is owed, as after
    /// <see cref="MarkReversedAsync"/>. Written before the void is sent. Were it written after, a lost answer or a crash
    /// would leave an 'authorized' payment without a hold, and a second check that allowed it would capture it.
    /// From 'authorized', and from 'created': a crash of Postgres may have taken 'authorized' back
    /// (<see cref="PaymentStoreOptions.AsyncAuthorizedCommit"/>), and the deny stands all the same.
    /// </summary>
    public Task<bool> MarkDeniedAsync(Guid paymentId, string messageKey, CancellationToken cancellationToken) =>
        MarkVoidOwedAsync(paymentId, "'created', 'authorized'", messageKey, cancellationToken);

    private async Task<bool> MarkVoidOwedAsync(Guid paymentId, string from, string messageKey, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            WITH voided AS (
                UPDATE payments
                SET status = 'voided', updated_at = now()
                WHERE id = $1 AND status IN ({from})
                RETURNING {FinalColumns}
            ),
            owed AS (
                INSERT INTO pending_payments (id, created_at, bank_void_owed)
                SELECT id, created_at, true FROM voided
                ON CONFLICT (id) DO UPDATE SET bank_void_owed = true, recovery_attempts = 0, retry_after = NULL
            )
            INSERT INTO outbox (topic, message_key, payload, traceparent)
            SELECT $2, $3, {FinalizedPayload}, $4 FROM voided
            """);

        AddFinalizedParameters(command, paymentId, messageKey);

        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>The bank holds no money for the voided payment and never will: the debt is paid, the row leaves the queue.</summary>
    public async Task SettleVoidAsync(Guid paymentId, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("DELETE FROM pending_payments WHERE id = $1 AND bank_void_owed");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = paymentId });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private void AddFinalizedParameters(NpgsqlCommand command, Guid paymentId, string messageKey)
    {
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = paymentId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Topics.PaymentsFinalized });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = messageKey });
        command.Parameters.Add(TraceParent());
    }

    // The trace the event is written in: of the request, or of the pass of recovery that finished the payment.
    private NpgsqlParameter<string?> TraceParent() => new() { TypedValue = traceEvents ? MessageTrace.Current : null };

    public async Task<Payment?> FindByIdAsync(Guid id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"SELECT {SelectColumns} FROM payments WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await ReadSingleAsync(command, cancellationToken);
    }

    public async Task<Payment?> FindByIdempotencyKeyAsync(long merchantId, string idempotencyKey, CancellationToken cancellationToken)
    {
        var sql = $"SELECT {SelectColumns} FROM payments WHERE merchant_id = $1 AND idempotency_key = $2";
        await using var command = dataSource.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = merchantId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = idempotencyKey });
        return await ReadSingleAsync(command, cancellationToken);
    }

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

    private static string OfPayments(string columns) => string.Join(", ", columns.Split(", ").Select(column => $"p.{column}"));

    private static async Task<Payment?> ReadSingleAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
            return null;

        return ConstructPayment(reader);
    }

    private static Payment ConstructPayment(NpgsqlDataReader reader)
    {
        return new Payment(
            Id: reader.GetGuid(0),
            MerchantId: reader.GetInt64(1),
            IdempotencyKey: reader.GetString(2),
            RequestHash: reader.GetString(3),
            Amount: reader.GetInt64(4),
            Currency: reader.GetString(5),
            Fee: reader.IsDBNull(6) ? null : reader.GetInt64(6),
            Status: PaymentStatusDb.Parse(reader.GetString(7)),
            CreatedAt: reader.GetFieldValue<DateTimeOffset>(8));
    }
}
