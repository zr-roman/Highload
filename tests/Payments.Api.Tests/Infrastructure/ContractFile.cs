namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// The reference events of tests/contracts, as PostgreSQL writes them to the outbox. The test of the sender compares its
/// SQL with them, and the tests of every consumer read them, webhook-service in Go included: a field renamed on one side
/// alone fails a test.
/// </summary>
public static class ContractFile
{
    public static string Read(string name) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "contracts", name));
}
