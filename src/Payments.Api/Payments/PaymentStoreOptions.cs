namespace Payments.Api.Payments;

/// <summary>How <see cref="PaymentStore"/> writes.</summary>
public sealed class PaymentStoreOptions
{
    /// <summary>
    /// 'authorized' is committed without waiting for the disk (synchronous_commit = off, for that statement alone). A
    /// crash of Postgres can take back those of the last moments, by default up to 0.6 s of them: such a payment is
    /// 'created' again, and recovery asks the bank for its decision, it does not authorize again. The insert and the final
    /// statuses always wait: idempotency and the outbox rest on them.
    /// </summary>
    public bool AsyncAuthorizedCommit { get; set; }

    /// <summary>
    /// The event of a payment carries the trace it was written in, through the outbox and Kafka to the batch of the ledger
    /// (<see cref="Platform.MessageTrace"/>). Sampled traces only, so at 1 % one event of a hundred pays for it. false: the
    /// trace of a payment ends with its outbox row.
    /// </summary>
    public bool TraceEvents { get; set; } = true;
}
