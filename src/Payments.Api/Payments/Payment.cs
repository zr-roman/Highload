namespace Payments.Api.Payments;

public enum PaymentStatus
{
    Created,

    /// <summary>
    /// The bank approved, the antifraud has not decided yet (the saga, stage 4)
    /// </summary>
    Authorized,

    Captured,

    Declined,

    /// <summary>
    /// No money is taken. Written before the void is sent to the bank after a deny of the antifraud or a timeout
    /// reversal, so the bank may still hold the money: the void is then owed (bank_void_owed in pending_payments)
    /// </summary>
    Voided,
}

public sealed record Payment(
    Guid Id,
    long MerchantId,
    string IdempotencyKey,
    string RequestHash,
    long Amount,
    string Currency,
    long? Fee,
    PaymentStatus Status,
    DateTimeOffset CreatedAt);

internal static class PaymentStatusDb
{
    public static string ToDb(this PaymentStatus status) => status switch
    {
        PaymentStatus.Created => "created",
        PaymentStatus.Authorized => "authorized",
        PaymentStatus.Captured => "captured",
        PaymentStatus.Declined => "declined",
        PaymentStatus.Voided => "voided",
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, null),
    };

    public static PaymentStatus Parse(string value) => value switch
    {
        "created" => PaymentStatus.Created,
        "authorized" => PaymentStatus.Authorized,
        "captured" => PaymentStatus.Captured,
        "declined" => PaymentStatus.Declined,
        "voided" => PaymentStatus.Voided,
        _ => throw new InvalidOperationException($"Unknown payment status '{value}'"),
    };
}
