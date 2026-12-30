using System.Text.Json;
using System.Text.Json.Serialization;

namespace Contracts;

/// <summary>Source-generated serializer for the messages: no reflection on the hot path.</summary>
/// <remarks>
/// As strict as webhook-service in Go, so that an event is right or wrong for every consumer. The Web defaults would also
/// read a number written as a string, "fee": "3000". The HTTP API has options of its own.
/// </remarks>
[JsonSourceGenerationOptions(
    JsonSerializerDefaults.Web,
    NumberHandling = JsonNumberHandling.Strict,
    Converters = [typeof(EventTimeConverter)])]
[JsonSerializable(typeof(PaymentCaptured))]
[JsonSerializable(typeof(PaymentFinalized))]
public sealed partial class ContractsJson : JsonSerializerContext
{
}
