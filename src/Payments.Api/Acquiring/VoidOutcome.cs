namespace Payments.Api.Acquiring;

/// <summary>What the bank says to a void: the compensation of the saga (stage 4) or a timeout reversal (stage 7).</summary>
public enum VoidOutcome
{
    /// <summary>The authorization is voided, now or before: no money is held.</summary>
    Voided,

    /// <summary>
    /// The bank has no decision for the payment and has not recorded the void (404). The emulator records the void of
    /// an unknown payment and answers <see cref="Voided"/>, so this is a broken contract: another bank, an old emulator.
    /// After a deny of the antifraud nothing is held, and the saga records 'voided' with a warning, as for 409: the
    /// authorization has been answered, none is on its way. A reversal keeps its debt: there one may still come.
    /// </summary>
    NotFound,

    /// <summary>
    /// The bank declined the payment (409): there is no authorization to void. Final: no later authorization of the same
    /// payment id is approved, and a reversal relies on it.
    /// </summary>
    Conflict,

    /// <summary>The call failed or timed out, or the circuit is open: the void may or may not have happened.</summary>
    Unknown,
}
