namespace Matrix.Tests;

/// <summary>The verdict of Ledger.Service --verify, read from what it wrote and how it exited.</summary>
public class SeriesVerificationTests
{
    [Theory]
    [InlineData(0, "Ledger verification: OK.", VerificationStatus.Passed)]
    [InlineData(1, "Ledger verification: FAILED.", VerificationStatus.Failed)]
    [InlineData(1, "The build failed.", VerificationStatus.NotCompleted)]       // dotnet run exits with 1 too
    [InlineData(1, "Ledger verification: 3 payments have no postings yet, waiting 30 s for the consumer.", VerificationStatus.NotCompleted)]
    [InlineData(0, "", VerificationStatus.NotCompleted)]
    public void Verdict_Needs_Both_The_Last_Line_And_The_Exit_Code(int exitCode, string last, VerificationStatus expected) =>
        Assert.Equal(expected, SeriesVerification.Of(exitCode, ["Ledger verification: captured in Payments.Api: 2.", last], ownData: true).Status);

    [Fact]
    public void Findings_Are_The_Lines_Of_The_Verification_Alone() =>
        Assert.Equal(["matched: 1.", "FAILED."],
            SeriesVerification.Of(1, ["warning: something else", "Ledger verification: matched: 1.", "Ledger verification: FAILED."], ownData: true).Findings);

    [Theory]
    [InlineData(VerificationStatus.Failed, true, true)]
    [InlineData(VerificationStatus.NotCompleted, true, true)]
    [InlineData(VerificationStatus.Failed, false, false)]
    [InlineData(VerificationStatus.NotCompleted, false, false)]
    [InlineData(VerificationStatus.Passed, true, false)]
    [InlineData(VerificationStatus.Pending, true, false)]
    [InlineData(VerificationStatus.Skipped, true, false)]
    public void Only_A_Bad_Verification_Of_Its_Own_Data_Rejects_The_Series(VerificationStatus status, bool ownData, bool rejects) =>
        Assert.Equal(rejects, new SeriesVerification(status, ownData, []).RejectsSeries);
}
