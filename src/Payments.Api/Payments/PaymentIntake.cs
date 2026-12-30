using Microsoft.Extensions.Options;

namespace Payments.Api.Payments;

/// <summary>
/// The first step of a payment, before the bank: its row in 'created', or the row its Idempotency-Key already has.
/// Written with other payments (<see cref="PaymentInsertBatcher"/>) or alone, by InsertBatching:Enabled.
/// </summary>
/// <remarks>
/// A conflict on the key does not say whose row is there. After a lost answer it may be the one this request has just
/// written: taken for a repeat of the client, it would get 202 with nobody working on it, and after 30 s recovery would
/// void a good payment. The id tells: it is made here for each request, a repeat of the client comes with another one.
/// </remarks>
public sealed class PaymentIntake(
    PaymentStore store,
    PaymentInserter inserter,
    PaymentInsertBatcher batcher,
    IOptions<InsertBatchingOptions> options,
    ILogger<PaymentIntake> logger)
{
    public async Task<Intake> TakeAsync(Payment payment, CancellationToken cancellationToken)
    {
        DateTimeOffset? inserted;
        if (!options.Value.Enabled)
            inserted = await inserter.TryInsertAsync(payment, cancellationToken);
        else if (batcher.TryInsert(payment, cancellationToken, out var batched))
            inserted = await batched;
        else
            return new Intake(IntakeResult.Overloaded, null);

        if (inserted is { } createdAt)
            return new Intake(IntakeResult.Own, payment with { CreatedAt = createdAt });

        // Not the token of the request: the row may be its own, and then somebody has to go on with it.
        var existing = await store.FindByIdempotencyKeyAsync(payment.MerchantId, payment.IdempotencyKey, CancellationToken.None);
        if (existing?.Id != payment.Id)
            return new Intake(IntakeResult.Existing, existing);

        PaymentIntakeLog.OwnRowFound(logger, payment.Id);
        return new Intake(IntakeResult.Own, existing);
    }
}

public enum IntakeResult
{
    /// <summary>The row is this request's, written now or by an attempt whose answer was lost: its saga is to be run.</summary>
    Own,

    /// <summary>The Idempotency-Key has a payment of another request, or had one a moment ago (no payment then).</summary>
    Existing,

    /// <summary>The group insert takes no more payments, its queue full or its writer stopped: nothing is written.</summary>
    Overloaded,
}

/// <param name="Payment">The row as it is in the database; not 'created' if recovery has been at it already.</param>
public sealed record Intake(IntakeResult Result, Payment? Payment);

internal static partial class PaymentIntakeLog
{
    [LoggerMessage(EventId = 1065, Level = LogLevel.Warning, Message = "Payment {PaymentId} was written by the attempt whose answer was lost, going on with it")]
    internal static partial void OwnRowFound(ILogger logger, Guid paymentId);
}
