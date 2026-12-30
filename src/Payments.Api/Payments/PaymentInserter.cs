using Npgsql;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

/// <summary>
/// The insert of one payment with a statement of its own, the same for all who need it: <see cref="PaymentIntake"/> with
/// the group insert off, and <see cref="PaymentInsertBatcher"/> for the payments of a batch the database refused.
/// </summary>
public sealed class PaymentInserter(PaymentStore store, InsertBatchingMetrics metrics, ILogger<PaymentInserter> logger)
{
    /// <summary>
    /// As <see cref="PaymentStore.TryInsertAsync"/>, sent once more if the answer is lost. Null does not say whose row is
    /// there: it may be this payment, written by the first attempt.
    /// </summary>
    public async Task<DateTimeOffset?> TryInsertAsync(Payment payment, CancellationToken cancellationToken)
    {
        try
        {
            return await UnknownOutcome.RetryOnceAsync(() => store.TryInsertAsync(payment, cancellationToken), e =>
            {
                metrics.OutcomeUnknown();
                PaymentInserterLog.Retrying(logger, e, payment.Id);
            });
        }
        catch (PostgresException e) when (IsWrittenAlready(e))
        {
            return null;
        }
    }

    /// <summary>
    /// ON CONFLICT looks at the idempotency key only. The first attempt, still running on the server when the second came,
    /// wrote the row between that look and the insert: the id is ours, so is the row.
    /// </summary>
    public static bool IsWrittenAlready(PostgresException e) =>
        e is { SqlState: PostgresErrorCodes.UniqueViolation, ConstraintName: "payments_pkey" };
}

internal static partial class PaymentInserterLog
{
    [LoggerMessage(EventId = 1064, Level = LogLevel.Warning, Message = "The insert of payment {PaymentId} ended without an answer, sending it once more")]
    internal static partial void Retrying(ILogger logger, Exception exception, Guid paymentId);
}
