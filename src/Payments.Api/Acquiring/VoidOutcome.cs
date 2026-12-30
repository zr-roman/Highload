namespace Payments.Api.Acquiring;

/// <summary>What the bank says to a void: the compensation of the saga (stage 4) or a timeout reversal (stage 7).</summary>
public enum VoidOutcome
{
    /// <summary>The authorization is voided, now or before: no money is held.</summary>
    Voided,

    /// <summary>
    /// The bank has no decision for the payment and has not recorded the void (404). The emulator records the void of
    /// an unknown payment and answers <see cref="Voided"/>, so this is a broken contract: another bank, an old emulator.
    /// The payment keeps its debt of a void: after a reversal the authorization may still come, and after a deny a bank
    /// that has approved the payment and does not know it is no proof that nothing is held.
    /// </summary>
    NotFound,

    /// <summary>
    /// The bank declined the payment (409): there is no authorization to void. Final: no later authorization of the same
    /// payment id is approved, and the debt of a void is paid.
    /// </summary>
    Conflict,

    /// <summary>The call failed or timed out: the void may or may not have happened.</summary>
    Unknown,

    /// <summary>
    /// The circuit of the merchant's pipeline is open, and the void was not sent. Or an attempt of this very call failed
    /// and opened it, so the void may have happened all the same, as with <see cref="Unknown"/>.
    /// </summary>
    Unavailable,
}
