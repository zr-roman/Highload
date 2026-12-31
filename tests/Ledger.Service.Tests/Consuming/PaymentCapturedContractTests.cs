using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using Ledger.Service.Consuming;
using Payments.Api.Tests.Infrastructure;

namespace Ledger.Service.Tests.Consuming;

/// <summary>The ledger reads the reference event of tests/contracts, the one Payments.Api is checked to write.</summary>
public sealed class PaymentCapturedContractTests
{
    [Fact]
    public void Reference_Event_Is_Read_Whole_And_May_Be_Booked()
    {
        var payment = JsonSerializer.Deserialize(ContractFile.Read("payment-captured.json"), ContractsJson.Default.PaymentCaptured)!;

        Assert.Equal(new PaymentCaptured(
            Guid.Parse("0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42"), MerchantId: 42, Amount: 150_000, Fee: 3_000, "RUB",
            CapturedAt: DateTimeOffset.Parse("2026-12-30T10:15:31.123456Z", CultureInfo.InvariantCulture),
            CreatedAt: DateTimeOffset.Parse("2026-12-30T10:15:29.987654Z", CultureInfo.InvariantCulture)), payment);
        Assert.Null(PaymentCapturedValidator.Validate(payment));
    }

    public static TheoryData<string, string> EventTimes
    {
        get
        {
            var times = new TheoryData<string, string>();
            foreach (var item in JsonNode.Parse(ContractFile.Read("event-times.json"))!.AsArray())
                times.Add((string)item!["time"]!, (string)item["utc"]!);

            return times;
        }
    }

    /// <summary>
    /// The forms of time that EventTimeConverter lets through, and the moments they mean, to the microsecond. The Go test of
    /// webhook-service reads the same file, so the two patterns cannot part on any of these. The history has this converter too.
    /// </summary>
    [Theory]
    [MemberData(nameof(EventTimes))]
    public void Allowed_Form_Of_Time_Is_Read_As_The_Same_Moment(string time, string utc)
    {
        var json = JsonNode.Parse(ContractFile.Read("payment-captured.json"))!;
        json["capturedAt"] = time;

        var payment = JsonSerializer.Deserialize(json.ToJsonString(), ContractsJson.Default.PaymentCaptured)!;

        Assert.Equal(utc, payment.CapturedAt.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture));
    }

    public static TheoryData<string> InvalidEvents => [.. ContractFile.InvalidEvents.Select(e => e.Name)];

    /// <summary>The ledger refuses what it must not book. It does not need createdAt, and it reads captured payments alone.</summary>
    [Theory]
    [MemberData(nameof(InvalidEvents))]
    public void Invalid_Event_Is_Treated_As_The_Contract_Says(string name)
    {
        var invalid = Assert.Single(ContractFile.InvalidEvents, e => e.Name == name);

        if (invalid.Topic != Topics.PaymentsCaptured)
        {
            Assert.Equal(InvalidEvent.DoesNotRead, invalid.Ledger);
            return;
        }

        var reason = ReasonToReject(invalid.Json);
        if (invalid.Ledger == InvalidEvent.Accepts)
        {
            Assert.Null(reason);
            return;
        }

        Assert.Equal(InvalidEvent.Rejects, invalid.Ledger);
        Assert.Contains(invalid.Field, reason, StringComparison.Ordinal);
    }

    // As PaymentsConsumer.Parse does: the serializer first, then the validator.
    private static string? ReasonToReject(string json)
    {
        try
        {
            return PaymentCapturedValidator.Validate(JsonSerializer.Deserialize(json, ContractsJson.Default.PaymentCaptured)!);
        }
        catch (JsonException e)
        {
            return e.Message;
        }
    }
}
