using Contracts;

namespace Ledger.Service.Consuming;

/// <summary>
/// Whether an event may be booked. JSON alone does not tell: a missing field becomes a zero or a null, all but the fee,
/// which is required, so even {"fee":0} is a <see cref="PaymentCaptured"/>. The invariants do not tell either: whatever
/// the amount and the fee are, the three postings sum to zero.
/// </summary>
public static class PaymentCapturedValidator
{
    /// <summary>
    /// Why the event must not be booked; null if it may be. The reason names the rule and not the values: it goes to the log.
    /// </summary>
    /// <remarks>
    /// CreatedAt is not checked: the ledger does not use it, and events written before stage 5 do not have it. Nor is
    /// CapturedAt compared with the clock: an old event is an event read again, and one from the future is two clocks
    /// that differ. Neither is a reason to lose a payment.
    /// </remarks>
    public static string? Validate(PaymentCaptured payment)
    {
        if (payment.PaymentId == Guid.Empty)
            return "paymentId is missing or empty";

        if (payment.MerchantId <= 0)
            return "merchantId is missing or not positive";

        // Not only a wrong posting: an amount near the end of bigint overflows the balance, the statement fails, and the
        // writer repeats the batch without end.
        if (payment.Amount is <= 0 or > PaymentLimits.MaxAmount)
            return "amount is missing or out of range";

        if (payment.Fee < 0 || payment.Fee > payment.Amount)
            return "fee is not between 0 and amount";

        if (payment.Currency != PaymentLimits.SupportedCurrency)
            return "currency is missing or not supported";

        if (payment.CapturedAt == default)
            return "capturedAt is missing";

        return null;
    }
}
