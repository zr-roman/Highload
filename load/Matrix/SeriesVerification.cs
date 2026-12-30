namespace Matrix;

public enum VerificationStatus
{
    /// <summary>The series is not over, or was stopped before the verification.</summary>
    Pending,

    /// <summary>--prefill: its captured payments are not in the ledger on purpose, so the verification could only fail.</summary>
    Skipped,
    Passed,
    Failed,

    /// <summary>It ended without a verdict: did not start, or lost a database. See ledger-verify.log.</summary>
    NotCompleted,
}

/// <summary>
/// Ledger.Service --verify after the last repeat: every captured payment against its postings, amounts and accounts too,
/// which the checks of a repeat do not look at. It covers the whole databases, not one repeat, so its verdict is of the series.
/// OwnData: the databases were emptied before the series (--fresh), so whatever it finds is of this series. Without that
/// the difference may be left by an earlier one, and it is only a warning.
/// </summary>
public sealed record SeriesVerification(VerificationStatus Status, bool OwnData, IReadOnlyList<string> Findings)
{
    private const string Prefix = "Ledger verification: ";

    public static SeriesVerification Pending(bool ownData) => new(VerificationStatus.Pending, ownData, []);

    public static SeriesVerification Skipped { get; } = new(VerificationStatus.Skipped, OwnData: true, []);

    /// <summary>
    /// By the last line of the verification and not by the exit code alone: dotnet run exits with 1 as well when it could
    /// not start the program.
    /// </summary>
    public static SeriesVerification Of(int exitCode, IEnumerable<string> output, bool ownData)
    {
        var lines = output.Where(line => line.StartsWith(Prefix, StringComparison.Ordinal)).Select(line => line[Prefix.Length..].Trim()).ToList();
        var status = (exitCode, lines.LastOrDefault()) switch
        {
            (0, "OK.") => VerificationStatus.Passed,
            (not 0, "FAILED.") => VerificationStatus.Failed,
            _ => VerificationStatus.NotCompleted,
        };
        return new SeriesVerification(status, ownData, lines);
    }

    /// <summary>No run of the series passes: the books of its own payments are wrong, or are not known to be right.</summary>
    public bool RejectsSeries => OwnData && (Status is VerificationStatus.Failed or VerificationStatus.NotCompleted);
}
