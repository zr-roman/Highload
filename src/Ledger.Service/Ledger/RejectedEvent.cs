namespace Ledger.Service.Ledger;

/// <summary>A message of Kafka that must not be booked, as it goes to rejected_events.</summary>
/// <param name="TimestampMs">
/// The timestamp of the message in Kafka. It tells apart two messages at the same offset of a topic that was deleted and
/// created anew.
/// </param>
/// <param name="Payload">The message as it was read; null for a message without a value.</param>
public sealed record RejectedEvent(string Topic, int Partition, long Offset, long TimestampMs, string Reason, byte[]? Payload);
