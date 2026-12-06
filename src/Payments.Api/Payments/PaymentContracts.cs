using Contracts;

namespace Payments.Api.Payments;

/// <summary>Request body of POST /payments. Amount is in kopecks.</summary>
public sealed record CreatePaymentRequest(long MerchantId, long Amount, string? Currency);

internal static class PaymentMapping
{
    public static PaymentResponse ToResponse(this Payment payment) => new(
        payment.Id,
        payment.MerchantId,
        payment.Amount,
        payment.Currency,
        payment.Fee,
        payment.Status.ToDb(),
        payment.CreatedAt);
}
