using System.Text.Json;
using Contracts;
using Ledger.Service.Consuming;
using static Ledger.Service.Tests.Infrastructure.LedgerData;

namespace Ledger.Service.Tests.Consuming;

/// <summary>What the ledger agrees to book. An event that came through JSON is any combination of values.</summary>
public sealed class PaymentCapturedValidatorTests
{
    private static readonly PaymentCaptured Valid = Payment(merchantId: 42);

    public static TheoryData<PaymentCaptured, string> Invalid => new()
    {
        { JsonSerializer.Deserialize("""{"fee":0}""", ContractsJson.Default.PaymentCaptured)!, "paymentId" },
        { Valid with { PaymentId = Guid.Empty }, "paymentId" },
        { Valid with { MerchantId = 0 }, "merchantId" },
        { Valid with { MerchantId = -1 }, "merchantId" },
        { Valid with { Amount = 0, Fee = 0 }, "amount" },
        { Valid with { Amount = -1_000, Fee = 0 }, "amount" },
        { Valid with { Amount = PaymentLimits.MaxAmount + 1 }, "amount" },
        { Valid with { Amount = long.MaxValue }, "amount" },
        { Valid with { Fee = -1 }, "fee" },
        { Valid with { Fee = long.MinValue }, "fee" },
        { Valid with { Fee = Valid.Amount + 1 }, "fee" },
        { Valid with { Currency = null! }, "currency" },
        { Valid with { Currency = "USD" }, "currency" },
        { Valid with { Currency = "rub" }, "currency" },
        { Valid with { CapturedAt = default }, "capturedAt" },
    };

    [Theory]
    [MemberData(nameof(Invalid), DisableDiscoveryEnumeration = true)]
    public void Event_That_Would_Spoil_The_Books_Is_Refused_For_Its_Field(PaymentCaptured payment, string field) =>
        Assert.StartsWith(field + " ", PaymentCapturedValidator.Validate(payment), StringComparison.Ordinal);

    [Fact]
    public void Limits_Themselves_Are_Allowed()
    {
        Assert.Null(PaymentCapturedValidator.Validate(Valid));
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { Amount = 1, Fee = 0 }));     // the fee is rounded down
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { Fee = Valid.Amount }));      // Fees:Bps 10000
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { Amount = PaymentLimits.MaxAmount }));
    }

    [Fact]
    public void Time_Is_No_Reason_To_Lose_A_Payment()
    {
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { CreatedAt = default }));     // written before stage 5
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { CapturedAt = DateTimeOffset.UtcNow.AddYears(-1) }));
        Assert.Null(PaymentCapturedValidator.Validate(Valid with { CapturedAt = DateTimeOffset.UtcNow.AddHours(1) }));
    }
}
