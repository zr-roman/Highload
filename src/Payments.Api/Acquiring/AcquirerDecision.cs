namespace Payments.Api.Acquiring;

public sealed record AcquirerDecision(AcquirerOutcome Outcome, string? AuthorizationCode = null)
{
    /// <summary>No answer to this one call: a 5xx or a timeout. The bank may well answer about the next payment.</summary>
    public static readonly AcquirerDecision Unknown = new(AcquirerOutcome.Unknown);

    /// <summary>
    /// No answer because the circuit breaker of the client is open: enough calls have failed lately for the bank to be
    /// taken as down, and the call did not reach it.
    /// </summary>
    public static readonly AcquirerDecision Unavailable = new(AcquirerOutcome.Unknown) { CircuitOpen = true };

    /// <summary>
    /// Set with <see cref="AcquirerOutcome.Unknown"/> alone, when the breaker is open. Recovery pauses then: the lookups
    /// of the rest of its pass would fail the same way (PaymentRecovery).
    /// </summary>
    public bool CircuitOpen { get; private init; }
}
