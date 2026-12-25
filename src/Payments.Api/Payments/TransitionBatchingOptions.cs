namespace Payments.Api.Payments;

/// <summary>
/// Group write of the transitions of the request path (stage 7): the payments that become 'authorized' at about the same
/// time are written by one statement, one commit for all of them, and those that become 'captured' by another.
/// </summary>
public sealed class TransitionBatchingOptions
{
    /// <summary>Off: every saga writes its transitions itself, as before stage 7.</summary>
    public bool Enabled { get; set; }

    /// <summary>At most so many payments in a statement; the others wait for the next one.</summary>
    public int MaxBatchSize { get; set; } = 100;

    public bool IsValid => MaxBatchSize > 0;
}
