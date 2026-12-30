namespace Payments.Api.Acquiring;

public sealed class AcquirerOptions
{
    public int LatencyMs { get; set; }
    public int DeclineRatePercent { get; set; } = 2;

    public Uri BaseAddress { get; set; } = new("http://localhost:5300/");
    public AcquirerMode Mode { get; set; } = AcquirerMode.Fake;

    /// <summary>
    /// The configuration binder takes any number for an enum, and every mode but Http means the stand-in: without the check
    /// of Mode a typo would approve payments that no bank has seen.
    /// </summary>
    public bool IsValid =>
        LatencyMs >= 0
        && DeclineRatePercent is >= 0 and <= 100
        && Enum.IsDefined(Mode)
        && BaseAddress is { IsAbsoluteUri: true, Scheme: "http" or "https" };
}