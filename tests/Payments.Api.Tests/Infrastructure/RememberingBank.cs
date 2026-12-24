using Payments.Api.Acquiring;
using Payments.Api.Payments;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// A bank that keeps its promises, as the emulator does (src/bank-emulator/bank.go): one decision per payment id, a void
/// is remembered even before the authorization, and an authorization that comes after it gets no hold. For the races of
/// the request with recovery, where what counts is whether the buyer's money is held in the end, not what was answered.
/// </summary>
public sealed class RememberingBank(Func<Task>? networkDelay = null) : IAcquirer
{
    private readonly Lock gate = new();
    private readonly Dictionary<Guid, AcquirerOutcome> decisions = [];

    /// <summary>Whether the buyer's money is held or taken: an approved authorization that nobody voided.</summary>
    public bool Holds(Guid paymentId)
    {
        lock (gate)
            return decisions.TryGetValue(paymentId, out var decision) && decision == AcquirerOutcome.Approved;
    }

    public async Task<AcquirerDecision> AuthorizeAsync(Payment payment, CancellationToken cancellationToken)
    {
        await DelayAsync();
        AcquirerOutcome decision;
        lock (gate)
        {
            if (!decisions.TryGetValue(payment.Id, out decision))
                decisions[payment.Id] = decision = AcquirerOutcome.Approved;
        }

        await DelayAsync();
        return new AcquirerDecision(decision);
    }

    public async Task<AcquirerDecision?> FindDecisionAsync(Guid paymentId, CancellationToken cancellationToken)
    {
        await DelayAsync();
        AcquirerDecision? decision;
        lock (gate)
            decision = decisions.TryGetValue(paymentId, out var found) ? new AcquirerDecision(found) : null;

        await DelayAsync();
        return decision;
    }

    public async Task<VoidOutcome> VoidAsync(Payment payment, CancellationToken cancellationToken)
    {
        await DelayAsync();
        lock (gate)
            decisions[payment.Id] = AcquirerOutcome.Voided;     // an unknown payment too

        await DelayAsync();
        return VoidOutcome.Voided;
    }

    private Task DelayAsync() => networkDelay?.Invoke() ?? Task.CompletedTask;
}
