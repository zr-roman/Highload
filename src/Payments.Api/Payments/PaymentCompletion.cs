using Contracts;
using Microsoft.Extensions.Options;
using Payments.Api.RateLimiting;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

public sealed class PaymentCompletion(
    PaymentStore store, PaymentTransitions transitions, IOptions<FeeOptions> feeOptions, MerchantQuotas quotas, PaymentsMetrics metrics, ILogger<PaymentCompletion> logger)
{
    // «Провести»: после allow антифрода или fail open, только из 'authorized' (сага).
    // Returns the fee; null if the payment had moved on.
    public async Task<long?> CaptureAsync(Payment payment, SagaPath path, CancellationToken cancellationToken)
    {
        var fee = feeOptions.Value.Calculate(payment.Amount);

        if (await transitions.CaptureAsync(payment.Id, fee, Key(payment), path, cancellationToken))
        {
            metrics.Captured(payment.Amount);
            return fee;
        }
        else
        {
            PaymentCompletionLog.CaptureSuperseded(logger, payment.Id);
            return null;
        }
    }

    // «Отклонить».
    public async Task<bool> DeclineOnBankDenialAsync(Payment payment, CancellationToken cancellationToken)
    {
        var statusChanged = await store.MarkDeclinedAsync(payment.Id, Key(payment), cancellationToken);

        if (statusChanged)
            metrics.Declined();

        return statusChanged;
    }

    // «Отменено»: the bank says it holds nothing. The metric of voids is the saga's, by reason (PaymentsMetrics.Voided).
    public async Task<bool> RecordVoidedAsync(Payment payment, CancellationToken cancellationToken) =>
        await store.MarkVoidedAsync(payment.Id, Key(payment), cancellationToken);

    // A deny of the antifraud: 'voided' before the void is sent, with the void owed to the bank (PaymentStore).
    public async Task<bool> DenyAsync(Payment payment, CancellationToken cancellationToken) =>
        await store.MarkDeniedAsync(payment.Id, Key(payment), cancellationToken);

    // Timeout reversal: 'voided' before the bank has confirmed anything, with the void owed to it (PaymentStore).
    public async Task<bool> ReverseAsync(Payment payment, CancellationToken cancellationToken) =>
        await store.MarkReversedAsync(payment.Id, Key(payment), cancellationToken);

    // The key of every event of a payment. A large merchant, one with a quota of its own, has its payments spread over
    // the partitions, of payments.captured and payments.finalized alike.
    private string Key(Payment payment) =>
        Topics.PaymentsCapturedKey(payment.MerchantId, payment.Id, spread: quotas.Of(payment.MerchantId).IsOverride);
}

internal static partial class PaymentCompletionLog
{
    [LoggerMessage(EventId = 1034, Level = LogLevel.Warning, Message = "Payment {PaymentId} moved on before its capture was recorded")]
    internal static partial void CaptureSuperseded(ILogger logger, Guid paymentId);
}
