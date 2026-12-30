using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using History.Service.Consuming;
using History.Service.History;
using Payments.Api.Tests.Infrastructure;

namespace History.Service.Tests;

/// <summary>The history reads the reference events of tests/contracts, the ones Payments.Api is checked to write.</summary>
public sealed class EventContractTests
{
    [Theory]
    [InlineData("captured", Topics.PaymentsCaptured, "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42", 3_000L, "2026-12-30T10:15:31.123456Z")]
    [InlineData("declined", Topics.PaymentsFinalized, "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c43", null, "2026-12-30T10:15:30.5Z")]
    [InlineData("voided", Topics.PaymentsFinalized, "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c44", null, "2026-12-30T10:15:32.123456Z")]
    public void Reference_Event_Becomes_A_Whole_Document(string status, string topic, string id, long? fee, string finalizedAt)
    {
        var document = HistoryConsumer.Parse(topic, ContractFile.Read($"payment-{status}.json"));

        Assert.Equal(new PaymentDocument(
            Guid.Parse(id), MerchantId: 42, Amount: 150_000, fee, "RUB", status,
            CreatedAt: DateTimeOffset.Parse("2026-12-30T10:15:29.987654Z", CultureInfo.InvariantCulture),
            FinalizedAt: DateTimeOffset.Parse(finalizedAt, CultureInfo.InvariantCulture)), document);
    }

    public static TheoryData<string> InvalidEvents => [.. ContractFile.InvalidEvents.Select(e => e.Name)];

    /// <summary>The history copies any currency and any amount PostgreSQL has, and refuses an event it could not order.</summary>
    [Theory]
    [MemberData(nameof(InvalidEvents))]
    public void Invalid_Event_Is_Treated_As_The_Contract_Says(string name)
    {
        var invalid = Assert.Single(ContractFile.InvalidEvents, e => e.Name == name);

        if (invalid.History == InvalidEvent.Accepts)
        {
            Assert.NotNull(HistoryConsumer.Parse(invalid.Topic, invalid.Json));
            return;
        }

        Assert.Equal(InvalidEvent.Rejects, invalid.History);
        var error = Assert.Throws<JsonException>(() => HistoryConsumer.Parse(invalid.Topic, invalid.Json));
        Assert.Contains(invalid.Field, error.Message, StringComparison.Ordinal);
    }

    /// <summary>The same events with one field spoiled; no value: the field is not there.</summary>
    [Theory]
    [InlineData("captured", "paymentId", null)]
    [InlineData("captured", "merchantId", null)]
    [InlineData("captured", "amount", "-1")]
    [InlineData("captured", "fee", "160000")]
    [InlineData("captured", "currency", null)]
    [InlineData("captured", "currency", "null")]
    [InlineData("captured", "capturedAt", null)]
    [InlineData("captured", "createdAt", null)]
    [InlineData("voided", "paymentId", null)]
    [InlineData("voided", "merchantId", "0")]
    [InlineData("voided", "amount", null)]
    [InlineData("voided", "currency", "null")]
    [InlineData("voided", "status", null)]
    [InlineData("voided", "status", "null")]
    [InlineData("voided", "status", "\"captured\"")]
    [InlineData("voided", "createdAt", null)]
    [InlineData("voided", "finalizedAt", null)]
    public void Event_With_A_Wrong_Field_Is_Refused_For_That_Field(string status, string field, string? value)
    {
        var json = JsonNode.Parse(ContractFile.Read($"payment-{status}.json"))!.AsObject();
        Assert.True(json.Remove(field));
        if (value is not null)
            json[field] = JsonNode.Parse(value);

        var topic = status == "captured" ? Topics.PaymentsCaptured : Topics.PaymentsFinalized;
        var error = Assert.Throws<JsonException>(() => HistoryConsumer.Parse(topic, json.ToJsonString()));

        Assert.StartsWith(field + " ", error.Message, StringComparison.Ordinal);
    }
}
