using System.Globalization;
using System.Text.Json;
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
}
