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
}
