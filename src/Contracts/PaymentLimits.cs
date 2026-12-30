namespace Contracts;

/// <summary>
/// What a payment may be, the same for both ends of <see cref="Topics.PaymentsCaptured"/>: Payments.Api refuses a request
/// outside these limits, the Ledger rejects an event outside them. Widening a limit means rolling out the Ledger first:
/// an old one would reject the new payments.
/// </summary>
public static class PaymentLimits
{
    /// <summary>
    /// The only currency. The accounts of the ledger do not name one, so a second currency takes accounts of its own and
    /// not just another value here.
    /// </summary>
    public const string SupportedCurrency = "RUB";

    /// <summary>
    /// 1 billion roubles in kopecks. Keeps the calculation of the fee in Payments.Api and the balances of the Ledger far
    /// away from the overflow of a long.
    /// </summary>
    public const long MaxAmount = 100_000_000_000;
}
