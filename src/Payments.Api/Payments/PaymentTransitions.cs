using Payments.Api.Telemetry;
using Platform;

namespace Payments.Api.Payments;

/// <summary>
/// The two transitions every successful payment makes, to 'authorized' and to 'captured': in a batch with those of other
/// requests (<see cref="TransitionBatcher{T}"/>) or with a statement of its own.
/// </summary>
/// <remarks>
/// Recovery always writes on its own: its payments are few, and it works on the rows the batches pass over.
/// What a batch has not written is written here by a statement of its own. It waits for whoever holds the row, and its
/// answer is final: false means that somebody else has moved the payment on.
/// </remarks>
public sealed class PaymentTransitions(
    PaymentStore store, AuthorizedBatcher authorized, CapturedBatcher captured, TransitionBatchingMetrics metrics)
{
    /// <summary>As <see cref="PaymentStore.MarkAuthorizedAsync"/>.</summary>
    public Task<bool> AuthorizeAsync(Guid paymentId, SagaPath path, CancellationToken cancellationToken) =>
        WriteAsync(authorized, paymentId, paymentId, PaymentStatus.Authorized, path,
            () => store.MarkAuthorizedAsync(paymentId, cancellationToken), cancellationToken);

    /// <summary>As <see cref="PaymentStore.MarkCapturedAsync"/>; false if the payment had moved on.</summary>
    public Task<bool> CaptureAsync(Guid paymentId, long fee, string messageKey, SagaPath path, CancellationToken cancellationToken) =>
        WriteAsync(captured, new Capture(paymentId, fee, messageKey, MessageTrace.Current), paymentId, PaymentStatus.Captured, path,
            async () => await store.MarkCapturedAsync(paymentId, fee, messageKey, cancellationToken) is not null, cancellationToken);

    private async Task<bool> WriteAsync<T>(
        TransitionBatcher<T> batcher, T transition, Guid paymentId, PaymentStatus to, SagaPath path, Func<Task<bool>> writeAlone,
        CancellationToken cancellationToken)
    {
        if (path == SagaPath.Recovery || !batcher.TryWrite(transition, out var batched))
            return await writeAlone();

        var answer = await batched;
        if (answer.IsWritten)
            return true;

        if (await writeAlone())
        {
            metrics.Alone(to.ToDb());
            return true;
        }

        // The attempt without an answer may have written it. Or recovery has, meanwhile: the saga may go on all the same,
        // its steps repeat without harm, and of two captures one wins. The row does not tell which it was, and then
        // payments.captured counts the capture twice, for recovery and for the request. Rare: recovery takes no payment
        // younger than StaleAfter. Not to count here would be worse: every lost answer would cost the metric a batch.
        return answer.SentAgain && (await store.FindByIdAsync(paymentId, cancellationToken))?.Status == to;
    }
}
