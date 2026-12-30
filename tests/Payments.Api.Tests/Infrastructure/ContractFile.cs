using System.Text.Json.Nodes;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// The reference events of tests/contracts, as PostgreSQL writes them to the outbox. The test of the sender compares its
/// SQL with them, and the tests of every consumer read them, webhook-service in Go included: a field renamed on one side
/// alone fails a test.
/// </summary>
public static class ContractFile
{
    public static string Read(string name) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "contracts", name));

    /// <summary>The events of invalid-events.json: each has one field spoiled and says what every consumer does with it.</summary>
    public static IReadOnlyList<InvalidEvent> InvalidEvents { get; } =
    [
        .. JsonNode.Parse(Read("invalid-events.json"))!.AsArray().Select(item => new InvalidEvent(
            (string)item!["name"]!, (string)item["topic"]!, (string)item["field"]!, item["event"]!.ToJsonString(),
            (string)item["ledger"]!, (string)item["history"]!)),
    ];
}

/// <param name="Field">The spoiled field: the reason of a refusal names it.</param>
/// <param name="Ledger">What the ledger does with the event: one of the constants below.</param>
/// <param name="History">What the history does with it.</param>
public sealed record InvalidEvent(string Name, string Topic, string Field, string Json, string Ledger, string History)
{
    public const string Accepts = "accepts";
    public const string Rejects = "rejects";
    public const string DoesNotRead = "does not read";
}
