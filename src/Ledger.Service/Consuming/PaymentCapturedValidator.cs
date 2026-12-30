using Contracts;

namespace Ledger.Service.Consuming;

/// <summary>
/// Whether an event may be booked: the rules of every consumer (<see cref="PaymentEventRules"/>) and the limits of the
/// ledger. The invariants do not tell a wrong event: whatever the amount and the fee are, the three postings sum to zero.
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
        if (PaymentEventRules.Validate(payment) is { } reason)
            return reason;

        // Not only a wrong posting: an amount near the end of bigint overflows the balance, the statement fails, and the
        // writer repeats the batch without end.
        if (payment.Amount > PaymentLimits.MaxAmount)
            return "amount is over the limit";

        if (payment.Currency != PaymentLimits.SupportedCurrency)
            return "currency is not supported";

        return null;
    }
}
