using System.Globalization;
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
}
