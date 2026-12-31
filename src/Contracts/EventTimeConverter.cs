using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace Contracts;

/// <summary>
/// The time of an event: one form for every consumer, whatever else the parser of its language reads. The serializer alone
/// takes a time without an offset for the local one of the machine: no error, and another moment in every time zone. The
/// parser of Go reads the offset +05:60 and an hour of one digit.
/// </summary>
/// <remarks>
/// The same pattern is in webhook-service (eventTimeForm in internal/inbox/inbox.go): change both, and
/// tests/contracts/invalid-events.json with them. Up to nine digits of the second: PostgreSQL writes six, but an event sent
/// again by hand may have the seven of .NET or the nine of Go. Offsets up to 14:00, the most DateTimeOffset holds.
/// </remarks>
public sealed partial class EventTimeConverter : JsonConverter<DateTimeOffset>
{
    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        // An exception without a message: the serializer puts in its own, with the path of the field.
        if (reader.TokenType != JsonTokenType.String || !Form().IsMatch(reader.GetString()!)
            || !reader.TryGetDateTimeOffset(out var time))
            throw new JsonException();

        return time;
    }

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value);

    // 2026-12-30T10:15:31Z or 2026-12-30T10:15:31.123456+03:00. That there is such a date, the reader checks.
    [GeneratedRegex(@"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-](0[0-9]|1[0-3]):[0-5][0-9]|[+-]14:00)\z", RegexOptions.CultureInvariant)]
    private static partial Regex Form();
}
