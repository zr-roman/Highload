using System.Text.Json;
using System.Text.Json.Serialization;

namespace Contracts;

/// <summary>
/// The time of an event, with its seconds and its offset, as RFC 3339 has it and webhook-service in Go reads it. The
/// serializer alone takes a time without an offset for the local one of the machine: no error, and another moment in every
/// time zone.
/// </summary>
public sealed class EventTimeConverter : JsonConverter<DateTimeOffset>
{
    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        // An exception without a message: the serializer puts in its own, with the path of the field.
        if (reader.TokenType != JsonTokenType.String || !HasSecondsAndOffset(reader.GetString()!)
            || !reader.TryGetDateTimeOffset(out var time))
            throw new JsonException();

        return time;
    }

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value);

    // 2026-12-30T10:15:31Z or 2026-12-30T10:15:31.123456+03:00; the rest of the form is checked by the reader.
    private static bool HasSecondsAndOffset(string text) =>
        text.Length > 16 && text[16] == ':' && text is ([.., 'Z'] or [.., '+' or '-', _, _, ':', _, _]);
}
