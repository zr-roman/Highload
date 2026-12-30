namespace Contracts;

/// <summary>
/// What holds for every event of a payment, whoever reads it. JSON alone does not tell: a missing field becomes a zero
/// or a null, so even {"fee":0} is a <see cref="PaymentCaptured"/>. A consumer adds the rules of its own: the ledger its
/// currency and its largest amount, the history the time of creation.
/// </summary>
/// <remarks>
/// A broken rule is final: the event is the same however often it is read. A consumer sets it aside and goes on, and
/// repeats only what may pass, such as a database that does not answer. The reason names the rule and not the values:
/// it goes to the log.
/// </remarks>
public static class PaymentEventRules
{
    /// <summary>Why the event is not one of a captured payment; null if it is.</summary>
    /// <remarks>
    /// CreatedAt is not checked: events written before stage 5 do not have it, and the ledger does not need it.
    /// </remarks>
    public static string? Validate(PaymentCaptured payment)
    {
        if (ValidatePayment(payment.PaymentId, payment.MerchantId, payment.Amount, payment.Currency) is { } reason)
            return reason;

        if (payment.Fee < 0 || payment.Fee > payment.Amount)
            return "fee is not between 0 and amount";

        if (payment.CapturedAt == default)
            return "capturedAt is missing";

        return null;
    }

    /// <summary>Why the event is not one of a declined or voided payment; null if it is.</summary>
    public static string? Validate(PaymentFinalized payment)
    {
        if (ValidatePayment(payment.PaymentId, payment.MerchantId, payment.Amount, payment.Currency) is { } reason)
            return reason;

        if (payment.Status is not (PaymentFinalStatus.Declined or PaymentFinalStatus.Voided))
            return "status is missing or not a final one";

        if (payment.CreatedAt == default)
            return "createdAt is missing";

        if (payment.FinalizedAt == default)
            return "finalizedAt is missing";

        return null;
    }

    private static string? ValidatePayment(Guid paymentId, long merchantId, long amount, string? currency)
    {
        if (paymentId == Guid.Empty)
            return "paymentId is missing or empty";

        if (merchantId <= 0)
            return "merchantId is missing or not positive";

        if (amount <= 0)
            return "amount is missing or not positive";

        // Null in spite of the type of the property: the serializer does not check it.
        if (string.IsNullOrEmpty(currency))
            return "currency is missing";

        return null;
    }
}
